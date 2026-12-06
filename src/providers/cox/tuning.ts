/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tuning.ts: Cox Contour TV provider module. Thin wrapper over the shared Comcast Polymer SPA factory in comcastPolymer.ts.
 */

import type { ProviderModule } from "../../types/index.ts";
import { createComcastPolymerProvider } from "../comcastPolymer.ts";
import { coxSignIn as signIn } from "./signIn.ts";

export const coxProvider: ProviderModule = createComcastPolymerProvider({

  debugCategory: "tuning:cox",
  guideUrl: "https://watchtv.cox.com/listings",
  presetSuffix: "-cox",
  profileDescription: "Cox Contour TV with in-page SPA channel switching. Set Channel Selector to the channel callSign (e.g., CNNHDP, ESPND) " +
    "or network name (e.g., CNN, ESPN).",
  profileName: "coxStream",
  profileSummary: "Cox Contour TV (SPA tuning, needs selector)",
  signIn,
  strategyName: "coxDirect"
});
