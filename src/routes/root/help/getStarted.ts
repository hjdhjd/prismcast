/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * getStarted.ts: Help's Get Started section: a fresh install to a first channel, and PrismCast's page as an app.
 */

import { ACTIONS, actionAttribute } from "../../kit/clientActions.shared.ts";
import type { HelpContext, HelpPiece } from "./piece.ts";
import { bullets, steps, table } from "./piece.ts";
import { escapeHtml, html } from "../../../utils/index.ts";
import type { HelpPiecesOf } from "./outline.shared.ts";
import { MINIMUM_BROWSERS } from "../minimumBrowsers.ts";

/**
 * Writes the Get Started section's pieces.
 * @param context - What the pieces read as Help renders.
 * @returns Each piece, by its id.
 */
export function getStartedPieces({ baseUrl }: HelpContext): Readonly<Record<HelpPiecesOf<"get-started">, HelpPiece>> {

  return {

    "add-to-channels-dvr": {

      // The playlist's address is the one the page was reached at, and its Copy is Connect a player's, which copies the same address.
      body: html("<p>Channels DVR gets PrismCast's channels from a playlist address.</p>",
        steps(
          html("In Channels DVR, go to <strong>Settings &rarr; Custom Channels</strong>."),
          html("Click <strong>Add Source</strong> and select <strong>M3U Playlist</strong> (a playlist is the list of PrismCast's channels that Channels DVR reads)."),
          html("Paste the playlist URL: <code>", escapeHtml(baseUrl + "/playlist"), "</code> <button type=\"button\" class=\"btn btn-tinted btn-sm\" ",
            actionAttribute("click", ACTIONS.copyOverviewAddress), " data-address=\"playlist\">Copy</button>"),
          html("Set <strong>Stream Format</strong> to <strong>HLS</strong> (the format PrismCast streams in).")),
        "<p>That's it...Channels DVR imports your channels on its own, and they show up in its guide. If a channel has a <strong>Channel Number</strong> and a ",
        "<strong>Station ID</strong>, the playlist carries them and Channels DVR uses them to match guide data.</p>",
        "<p>The address shown is the one you opened this page with. If Channels DVR runs on a different machine, use the PrismCast machine's name or IP address ",
        "in place of <code>localhost</code>. After you change your services or channels, reload the playlist in Channels DVR to pick up the change.</p>"),
      next: "add-to-plex",
      note: html("Choose your services first. Until you've saved your list of services, the playlist carries every channel that's turned on...including ",
        "channels on services you don't have. And until that list is saved, a channel that fails doesn't fall back to another service."),
      related: [ "choose-services", "number-channels", "tag-playlists", "tune-times" ],
      title: "Add PrismCast to Channels DVR"
    },

    "add-to-dock-or-home-screen": {

      body: html("<p>PrismCast's page can sit in your Dock or on your Home Screen like any other app. It opens in a window of its own, in your theme's ",
        "colors, with no address bar in the way.</p>",
        "<p>On an iPhone or iPad:</p>",
        steps(
          html("In <strong>Safari</strong>, open PrismCast's page. From a phone or tablet, that's your PrismCast computer's address, such as ",
            "<code>http://192.168.1.10:5589</code>."),
          html("Tap the <strong>Share</strong> button, then <strong>View More</strong>, then <strong>Add to Home Screen</strong>. If you see an ",
            "<strong>Open as Web App</strong> switch, leave it on."),
          html("Tap <strong>Add</strong>. PrismCast's icon lands on your Home Screen.")),
        "<p>On a Mac:</p>",
        steps(
          html("In <strong>Safari</strong>, open PrismCast's page."),
          html("Click the <strong>Share</strong> button, then <strong>Add to Dock</strong>, then click <strong>Add</strong>. PrismCast's icon lands in your Dock.")),
        "<p>Using Chrome on a computer instead? Open Chrome's menu, choose <strong>Cast, save, and share</strong>, then <strong>Install page as ",
        "app</strong>.</p>"),
      note: html("The app opens the address you added it from. If your PrismCast computer's address changes, remove the app and add it again from the new ",
        "address."),
      related: [ "what-you-need", "run-as-service" ],
      title: "Add PrismCast to your Dock or Home Screen"
    },

    "add-to-plex": {

      body: html("<p>Plex sees PrismCast as an HDHomeRun tuner on your network (an HDHomeRun is a network TV tuner that Plex already supports).</p>",
        steps(
          html("In Plex, go to <strong>Settings &rarr; Live TV &amp; DVR</strong> and click <strong>Set Up Plex DVR</strong>."),
          html("Plex looks for tuners on your network and lists PrismCast. Select it."),
          html("If Plex doesn't list it, enter the address of the machine PrismCast runs on, followed by <code>:5004</code>, like this: ",
            "<code>&lt;your-prismcast-host&gt;:5004</code>."),
          html("Let Plex finish its setup. It imports PrismCast's channels.")),
        "<p>Plex shows each channel under its <strong>Channel Number</strong>. A channel without one gets a number from 1000 up. Running PrismCast in Docker? ",
        "Expect to enter the address yourself...Plex's search doesn't reach into the container.</p>",
        "<p>The port, the name Plex shows, and the switch for being found on the network are all under <strong>Settings &rarr; General</strong>, in ",
        "<strong>Channels DVR and Plex</strong>.</p>",
        "<p>Plex lists your channels but can't play them? Plex plays each channel from PrismCast's web port, 5589...it needs to reach that port as well as ",
        "5004.</p>"),
      next: "run-as-service",
      note: html("The numbers PrismCast assigns can change when your lineup changes - including when a PrismCast update adds channels...if you want a channel to ",
        "keep its place in Plex's guide, give it a <strong>Channel Number</strong> of its own."),
      related: [ "choose-services", "number-channels", "turn-channels-on-or-off" ],
      title: "Add PrismCast to Plex"
    },

    "choose-services": {

      body: html("<p>Tell PrismCast which TV services you have, then log in to each one.</p>",
        steps(
          html("Open the <strong>Channels</strong> tab. On a new install, <strong>Service Setup</strong> opens on its own...any time after that, it's under ",
            "<strong>Manage Channels &rarr; Service Setup</strong>."),
          html("Check the services you have, then drag them into the order you want PrismCast to try them in. Click <strong>Next</strong>...Service Setup ",
            "shows the first service on your list."),
          html("Click <strong>Log in</strong>. PrismCast opens that service in its Chrome window, on the machine PrismCast runs on, and gives you 15 minutes to ",
            "log in."),
          html("Log in there, then come back and click <strong>Done</strong>. Service Setup moves on to your next service while PrismCast checks the login in ",
            "the background...the result pops up on the page. Not ready to log in to one? Click <strong>Skip</strong> and come back to it later. ",
            "(<strong>Skip Setup</strong> is a different button - it ends Service Setup altogether.)"),
          html("After your last service, click <strong>Finish</strong>.")),
        "<p>PrismCast tunes each channel from the first service on your list that carries it, and works its way down the list if that one fails. A channel ",
        "that's only on services you left unchecked stays out of your playlist and your Plex lineup (the channel lists Channels DVR and Plex read).</p>",
        "<p>Chrome remembers your logins across restarts. Services do log you out from time to time...A service keeps asking me to log in covers that. If ",
        "PrismCast runs on another machine or in Docker, you'll need screen sharing to reach its Chrome window...Displays, headless servers and remote access ",
        "shows how.</p>"),
      next: "add-to-channels-dvr",
      note: html("While a login is open, PrismCast won't start any new streams - recordings included - until you click <strong>Done</strong> or ",
        "<strong>Skip</strong>. Pick a moment when nothing is about to record."),
      related: [ "log-in-to-a-service", "rank-services", "turn-on-automatic-login", "keeps-asking-to-log-in" ],
      title: "Choose your services and log in"
    },

    "run-as-service": {

      body: html("<p>Run PrismCast as a service (a program your computer keeps running in the background) and it starts when you log in to your computer, and ",
        "comes back on its own if it crashes. On Windows it comes back up to three times in a row...that's Task Scheduler's limit.</p>",
        steps(
          html("If PrismCast is running in a terminal, stop it there first with Ctrl-C. Only one PrismCast can run at a time."),
          html("In a terminal, type <code>prismcast service install</code> and press Enter. When you see \"Service installed successfully.\", PrismCast is ",
            "running in the background.")),
        "<p>One command to install, runs in the background. The command uses the service manager your system already has. As a service, PrismCast can also ",
        "restart itself when a setting marked <strong>Restart</strong> needs it.</p>",
        "<p><code>prismcast service status</code> tells you whether the service is installed and running. <code>prismcast service stop</code>, ",
        "<code>prismcast service start</code> and <code>prismcast service restart</code> do what they say. On Windows, a service you stop stays stopped until ",
        "you run <code>prismcast service start</code>. On macOS and Linux it comes back the next time you log in. <code>prismcast service uninstall</code> ",
        "removes the service...your settings and channels stay where they are.</p>",
        "<p>Using Docker? You don't need any of this...the compose file from the README restarts the container unless you stop it.</p>"),
      next: "add-to-dock-or-home-screen",
      note: html("The service starts when you log in to the machine. If the machine reboots unattended, set the computer to log that user account in ",
        "automatically when it starts up, so PrismCast comes back with it. On Linux, the service also stops a few seconds after you log out...stay logged in to ",
        "keep it running."),
      related: [ "update-prismcast", "platform-notes", "macos-blocks-node", "read-the-logs" ],
      title: "Run PrismCast as a service"
    },

    "what-prismcast-does": {

      body: html("<p>PrismCast takes live TV you can already watch in a web browser and turns it into channels that Channels DVR and Plex can play and ",
        "record.</p>",
        "<p>Here's what happens when you tune a channel:</p>",
        steps(
          html("Your player (Channels DVR or Plex) asks PrismCast for the channel."),
          html("PrismCast opens that channel's page in its own Chrome window and starts it playing."),
          html("PrismCast captures the picture and sound and sends them to your player as a live stream.")),
        "<p>Channels DVR sees PrismCast as a playlist of channels. Plex sees it as an HDHomeRun (a network TV tuner Plex already supports). You can have ",
        "several channels playing at once.</p>",
        "<p>Where a site allows it, PrismCast skips the capture and passes along the site's own stream instead...same quality as the site, far less work for ",
        "your computer.</p>",
        "<p>PrismCast's priorities are reliability first, then keeping a playing stream healthy, then speed.</p>"),
      next: "what-you-need",
      note: html("Most channels need a subscription. PrismCast plays a channel through your own login to the service that carries it, so it plays what your ",
        "account can already watch in a browser."),
      related: [ "what-you-need", "capture-limits", "tune-times" ],
      title: "What PrismCast does"
    },

    "what-you-need": {

      body: html("<p>You can run PrismCast one of two ways:</p>",
        bullets(
          html("<strong>The Docker image</strong>, which comes with its own Chrome, Node.js and virtual display. It lives on GitHub's container ",
            "registry...<code>ghcr.io/hjdhjd/prismcast</code>. The image is for computers with Intel processors."),
          html("<strong>A computer running macOS, Linux or Windows</strong>, with a Node.js release that's still in long-term support (22.20 or later) and the ",
            "current release of Google Chrome.")),
        "<p>Older Node.js releases, older Chrome releases and Chromium aren't supported.</p>",
        table([ "You also need", "Details" ], [
          [ html("A computer that stays on"), html("It needs to be on whenever you watch or record.") ],
          [ html("Hardware acceleration (recommended)"), html("A graphics chip Chrome can use to encode video...it keeps the load on your computer down. Macs ",
            "have it built in, and the Docker image can use an Intel GPU. PrismCast works without it, it's just harder on your CPU.") ],
          [ html("Memory"), html("2 GB or more is recommended.") ],
          [ html("A display"), html("Chrome runs in a real window, so it needs a display to open on. A Mac works with no monitor attached, and the Docker image ",
            "brings its own display. A Linux machine with no monitor needs a virtual display. A Windows machine with no monitor will likely need a stand-in ",
            "too...a virtual display driver (software that acts as a monitor) or an HDMI dummy plug (a small plug that acts as one). The size of that display ",
            "doesn't matter.") ],
          [ html("A player"), html("Channels DVR, Plex, or anything else that plays HLS or MPEG-TS streams (the two video formats PrismCast serves).") ],
          [ html("A browser for the webUI"), html(MINIMUM_BROWSERS, ", on whatever you open PrismCast's pages with...a computer, a tablet or a phone. Older ",
            "browsers aren't supported.") ],
          [ html("Your TV services"), html("Most channels only play once you've logged in to a service you subscribe to.") ]
        ]),
        "<p>Each channel playing at once uses more of everything...memory, CPU and GPU.</p>"),
      next: "choose-services",
      note: html("The size of your display doesn't limit picture quality...a capture matches what the channel delivers, up to your ",
        "<strong>Quality Preset</strong>."),
      related: [ "displays-and-remote-access", "platform-notes", "choose-a-quality-preset" ],
      title: "What you need"
    }
  };
}
