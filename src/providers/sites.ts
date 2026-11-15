/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sites.ts: The builtin site rows of every service with no provider folder of its own.
 */
import type { BuiltinDomainConfig } from "../types/index.ts";

/* The builtin site rows whose service has no folder of its own under providers/. A row whose service has a provider folder sits in that folder's sites.ts
 * instead, and the providers' registry composes these rows and every folder's into the builtin site table.
 */
export const SITE_ROWS: Readonly<Record<string, BuiltinDomainConfig>> = {

  "abc.com": { profile: "keyboardMultiVideo", service: "ABC.com" },
  "aetv.com": { profile: "fullscreenApi", service: "A&E" },
  "c-span.org": { dismissSelector: ".videoAdUiSkipButtonExperimentalText", profile: "brightcove", service: "C-SPAN.org" },
  "cbs.com": { dismissSelector: "#mvpd__getstarted", profile: "keyboardIframe", service: "CBS.com" },
  "cnbc.com": { profile: "fullscreenApi", service: "CNBC.com" },
  // CNN.com renders a Piano subscription offer into a fixed bar at the bottom of the page that stacks above the fullscreened video, so hideSelector keeps it out
  // of the capture. The bar's close control sits inside a cross-origin checkout iframe, which a synthetic dismissal click cannot reach.
  "cnn.com": { hideSelector: "#piano-bottom-bar", profile: "fullscreenApi", service: "CNN.com" },
  "disneynow.com": { profile: "disneyNow", service: "DisneyNOW" },
  // Disney+'s profile selection screen lists its profiles as list items, each holding one button, and the first profile's list item comes first in the
  // document (measured 2026-11-13), so the tile's first match is the first profile's button.
  "disneyplus.com": { iconUrl: "https://static-assets.bamgrid.com/product/disneyplus/favicons/apple-touch-icon-aurora.d3af81fe0571b495a3c80ff8c3d0c8e7.png",
    profile: "disneyPlus", profilePicker: { kind: "route", lock: ["/enter-pin"], path: "/profiles/select", tile: "[role=\"listitem\"] button" },
    service: "Disney+", serviceTag: "disneyplus" },
  "espn.com": { profile: "keyboardMultiVideo", service: "ESPN.com" },
  "foodnetwork.com": { profile: "fullscreenApi", service: "Food Network" },
  "foxbusiness.com": { profile: "embeddedDynamicMultiVideo", service: "Fox Business" },
  "foxnews.com": { profile: "embeddedDynamicMultiVideo", service: "Fox News" },
  "foxsports.com": { profile: "fullscreenApi", service: "Fox Sports" },
  "france24.com": { profile: "embeddedVolumeLock", service: "France 24" },
  "freeform.com": { profile: "fullscreenApi", service: "Freeform" },
  "fyi.tv": { profile: "fullscreenApi", service: "FYI" },
  "golfchannel.com": { profile: "fullscreenApi", service: "Golf Channel" },
  "history.com": { profile: "fullscreenApi", service: "History.com" },
  "lakeshorepbs.org": { profile: "embeddedPlayer", service: "Lakeshore PBS" },
  "ms.now": { profile: "keyboardDynamic", service: "MS NOW" },
  "mylifetime.com": { profile: "fullscreenApi", service: "Lifetime" },
  "nationalgeographic.com": { profile: "keyboardDynamicMultiVideo", service: "Nat Geo" },
  "nba.com": { profile: "fullscreenApi", service: "NBA.com" },
  // NBC.com enforces a session limit that cuts the stream after roughly four continuous hours of playback, so maxContinuousPlayback (measured in hours) drives a
  // proactive page reload just before that cap is reached.
  "nbc.com": { maxContinuousPlayback: 4, profile: "keyboardDynamic", service: "NBC.com" },
  "paramountplus.com": { dismissSelector: ".ppp-watch", iconUrl: "https://www.paramountplus.com/assets/images/pplus_App_Icon-Blue-144x144.png",
    profile: "fullscreenApi", profilePicker: { kind: "route", lock: ["/user-profile/enter-pin"], path: "/user-profile/whos-watching",
      tile: ".vds-interactive-avatar" }, service: "Paramount+", serviceTag: "paramountplus" },
  "starz.com": { profile: "fullscreenApi", service: "Starz" },
  "tbs.com": { profile: "fullscreenApi", service: "TBS.com" },
  "tntdrama.com": { profile: "fullscreenApi", service: "TNT" },
  "trutv.com": { profile: "fullscreenApi", service: "truTV" },
  "usanetwork.com": { channelWebsite: true, iconUrl: "https://usanetwork.asset.viewlift.com/images/brand/2025/09/30/usa_favicon-1759230411162.ico",
    profile: "keyboardDynamicMultiVideo", service: "USA Network", serviceTag: "usa" },
  "vh1.com": { profile: "fullscreenApi", service: "VH1.com" },
  "watchhallmarktv.com": { profile: "fullscreenApi", service: "Hallmark" },
  "weatherscan.net": { profile: "staticPage", service: "Weatherscan" },
  "windy.com": { profile: "staticPage", service: "Windy" },
  "wttw.com": { profile: "fullscreenApi", service: "WTTW" },
  "youtube.com": { profile: "keyboardDynamic", service: "YouTube" }
};
