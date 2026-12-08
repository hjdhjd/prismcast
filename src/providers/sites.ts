/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sites.ts: The builtin site rows of every service with no provider folder of its own.
 */

import type { BuiltinDomainConfig } from "../types/index.ts";
import { discoverySignIn } from "./discovery/signIn.ts";

/* The builtin site rows whose service has no folder of its own under providers/. A row whose service has a provider folder sits in that folder's sites.ts
 * instead, and the providers' registry composes these rows and every folder's into the builtin site table.
 */
export const SITE_ROWS: Readonly<Record<string, BuiltinDomainConfig>> = {

  "abc.com": { iconUrl: "https://abc.com/favicon.ico", profile: "multiVideo", service: "ABC.com" },
  "aetv.com": { profile: "standard", service: "A&E" },
  "c-span.org": { dismissSelector: ".videoAdUiSkipButtonExperimentalText", profile: "brightcove", service: "C-SPAN.org" },
  "cbs.com": { dismissSelector: "#mvpd__getstarted", profile: "embeddedPlayer", service: "CBS.com" },
  "cnbc.com": { profile: "standard", service: "CNBC.com" },
  // CNN.com renders a Piano subscription offer into a fixed bar at the bottom of the page that stacks above the fullscreened video, so hideSelector keeps it out
  // of the capture. The bar's close control sits inside a cross-origin checkout iframe, which a synthetic dismissal click cannot reach.
  "cnn.com": { hideSelector: "#piano-bottom-bar", iconUrl: "https://www.cnn.com/media/sites/cnn/apple-touch-icon.png", profile: "standard", service: "CNN.com" },
  "disneynow.com": { iconUrl: "https://cdn1.edgedatg.com/aws/disneynow/prod/images/favicon/apple-touch-icon.png", profile: "disneyNow", service: "DisneyNOW" },
  // Disney+'s profile selection screen lists its profiles as list items, each holding one button, and the first profile's list item comes first in the
  // document (measured 2026-11-13), so the tile's first match is the first profile's button.
  "disneyplus.com": { iconUrl: "https://www.disneyplus.com/apple-touch-icon.png", profile: "disneyPlus",
    profilePicker: { kind: "route", lock: ["/enter-pin"], path: "/profiles/select", tile: "[role=\"listitem\"] button" }, service: "Disney+", serviceTag: "disneyplus" },
  "espn.com": { profile: "multiVideo", service: "ESPN.com" },
  // Food Network's site sits on the platform Discovery Networks' does and shows the same Legal Terms and Privacy prompt, which a profile agrees to at each site
  // apart, so the row's dismissal is that record's agree control and the overlay poll clicks it in a tune's phases as it does on the service's own pages.
  "foodnetwork.com": { dismissSelector: discoverySignIn.steps?.agree, iconUrl: "https://www.foodnetwork.com/favicon.ico", profile: "standard",
    service: "Food Network" },
  "foxbusiness.com": { profile: "embeddedDynamicMultiVideo", service: "Fox Business" },
  "foxnews.com": { profile: "embeddedDynamicMultiVideo", service: "Fox News" },
  "foxsports.com": { profile: "standard", service: "Fox Sports" },
  "france24.com": { iconUrl: "https://www.france24.com/favicon.ico", profile: "embeddedVolumeLock", service: "France 24" },
  "freeform.com": { iconUrl: "https://www.freeform.com/favicon.ico", profile: "standard", service: "Freeform" },
  "golfchannel.com": { profile: "standard", service: "Golf Channel" },
  "history.com": { profile: "standard", service: "History.com" },
  "lakeshorepbs.org": { iconUrl: "https://video.lakeshorepbs.org/favicons/favicon-180x180.png", profile: "embeddedPlayer", service: "Lakeshore PBS" },
  "ms.now": { iconUrl: "https://www.ms.now/wp-content/uploads/2025/10/cropped-msnow-logo-favicon.webp?w=180", profile: "dynamic", service: "MS NOW" },
  "mylifetime.com": { profile: "standard", service: "Lifetime" },
  "nationalgeographic.com": { profile: "multiChannelThumbnails", service: "Nat Geo" },
  "nba.com": { profile: "standard", service: "NBA.com" },
  // NBC.com enforces a session limit that cuts the stream after roughly four continuous hours of playback, so maxContinuousPlayback (measured in hours) drives a
  // proactive page reload just before that cap is reached.
  "nbc.com": { iconUrl: "https://www.nbc.com/generetic/images/apple-touch-icon.png", maxContinuousPlayback: 4, profile: "dynamic", service: "NBC.com" },
  "paramountplus.com": { dismissSelector: ".ppp-watch", iconUrl: "https://www.paramountplus.com/assets/images/pplus_App_Icon-Blue-144x144.png",
    profile: "standard", profilePicker: { kind: "route", lock: ["/user-profile/enter-pin"], path: "/user-profile/whos-watching",
      tile: ".vds-interactive-avatar" }, service: "Paramount+", serviceTag: "paramountplus" },
  "starz.com": { iconUrl: "https://www.starz.com/assets/starz/images/favicon.ico", profile: "standard", service: "Starz" },
  "tbs.com": { iconUrl: "https://www.tbs.com/favicon.ico", profile: "standard", service: "TBS.com" },
  "tntdrama.com": { iconUrl: "https://www.tntdrama.com/favicon.ico", profile: "standard", service: "TNT" },
  "trutv.com": { iconUrl: "https://www.trutv.com/favicon.ico", profile: "standard", service: "truTV" },
  "usanetwork.com": { channelWebsite: true, iconUrl: "https://usanetwork.asset.viewlift.com/images/brand/2025/09/30/usa_favicon-1759230411162.ico",
    profile: "multiChannelThumbnails", service: "USA Network", serviceTag: "usa" },
  "vh1.com": { iconUrl: "https://www.vh1.com/favicon.ico", profile: "standard", service: "VH1.com" },
  "weatherscan.net": { iconUrl: "https://weatherscan.net/favicons/apple-touch-icon.png", profile: "staticPage", service: "Weatherscan" },
  "windy.com": { iconUrl: "https://www.windy.com/img/favicon.png", profile: "staticPage", service: "Windy" },
  "wttw.com": { iconUrl: "https://video.wttw.com/favicons/favicon-180x180.png", profile: "standard", service: "WTTW" },
  "youtube.com": { iconUrl: "https://m.youtube.com/static/apple-touch-icon-180x180-precomposed.png", profile: "dynamic", service: "YouTube" }
};
