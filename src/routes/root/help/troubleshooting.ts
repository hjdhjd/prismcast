/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * troubleshooting.ts: Help's Troubleshooting section: one piece per symptom, then the known limitations.
 */

import { NAME_LISTS, bullets, readTuneServices, steps } from "./piece.ts";
import { escapeHtml, html } from "../../../utils/index.ts";
import type { HelpPiece } from "./piece.ts";
import type { HelpPiecesOf } from "./outline.shared.ts";

// The words for how many services a sentence names after listing them, from two up, the services whose every tune is slow being several.
const COUNT_WORDS: readonly string[] = [ "two", "three", "four", "five", "six", "seven", "eight", "nine" ];

/**
 * Writes the Troubleshooting section's pieces.
 * @returns Each piece, by its id.
 */
export function troubleshootingPieces(): Readonly<Record<HelpPiecesOf<"troubleshooting">, HelpPiece>> {

  const { slow } = readTuneServices();

  return {

    "all-tuners-in-use": {

      body: html("<p>PrismCast turned a tune away for now. It answers \"All Tuners In Use\" when every stream is in use. The other reasons below can turn a ",
        "tune away even with nothing playing...a full set of tuners is only one of the things that make it turn a tune away. On Channels DVR, a Chrome relaunch ",
        "that's pending and a service at its stream limit can answer with those same words, and an open login answers without them.</p>",
        steps(
          html("Is a login open, in the <strong>Service Login</strong> box or in Service Setup? While it is, PrismCast starts no new streams and every tune ",
            "fails. Finish logging in and click <strong>Done</strong>. A login left open closes on its own after 15 minutes."),
          html("Look at the stream count at the top of PrismCast's page...\"10/10 streams\", say. If every stream is in use, wait for one to end, or raise ",
            "<strong>Max Concurrent Streams</strong> under <strong>Settings &rarr; General</strong>, in <strong>Streams</strong>."),
          html("Does the top of the page say <strong>Chrome relaunch pending</strong>? Chrome can't start a capture right now. PrismCast relaunches it once no ",
            "stream is active, and turns new tunes away until Chrome is ready again."),
          html("Some services play only so many streams at once on one account. The log then says that service \"is at its stream limit\". Wait for one of its ",
            "streams to end."),
          html("None of these? Give it a minute and tune again...then restart PrismCast."))),
      note: html("Plex counts <strong>Max Concurrent Streams</strong> as its number of tuners. Each stream is a tab in PrismCast's Chrome, so each one you allow ",
        "adds to the load on your computer."),
      related: [ "chrome-offline", "log-in-to-a-service", "what-you-need" ],
      title: "All tuners are in use"
    },

    "automatic-login-stops": {

      body: html("<p>Automatic login stops at any step only a person can do - an emailed code, a human check (Sling TV's login page may show one), a login ",
        "Chrome has no saved password for, or a login page that asks for the password again after the saved one goes in. The login alert then says so after ",
        "the service's name: \"needs you to log in. PrismCast couldn't finish logging in to\" the service \"automatically.\", followed by the reason.</p>",
        steps(
          html("Click <strong>Log in</strong> on that alert line. A stopped service's line has no <strong>Dismiss</strong>...it stays until a login is ",
            "confirmed or you turn the service's <strong>Automatic login</strong> off, and PrismCast doesn't try that login again on its own."),
          html("Finish logging in in PrismCast's Chrome window. When Chrome offers to save or update the password, accept it."),
          html("Click <strong>Done</strong>. Once PrismCast's check confirms the login, automatic login takes over again the next time the service logs you ",
            "out.")),
        "<p>A channel website's line reads \"PrismCast couldn't finish linking\" the site \"to your TV provider automatically.\" instead, ",
        "and so do Fox One's and Discovery Networks'. The same three steps clear it. You don't have to step in, though...PrismCast tries the site again on its ",
        "own while nothing is playing - an hour later, then six hours later, then once a day, and soon after you update PrismCast, once nothing has streamed for ",
        "five minutes - until the site is linked or you log in to it yourself. While it's trying again, the line goes back to a plain \"needs you to log in.\", ",
        "and the reason comes back if that try doesn't make it either. Those tries need a TV provider you're logged in to, no login open and Chrome running...if ",
        "a try finds otherwise, the line stays a plain \"needs you to log in.\" and the tries stop until PrismCast finds a TV provider logged in again or a tune ",
        "finds the site asking.</p>",
        "<p>A channel website's line keeps its <strong>Dismiss</strong>. Clicking it ends those tries until a tune finds the site asking again. ",
        "Fox One's and Discovery Networks' lines have no <strong>Dismiss</strong> while they're stopped.</p>"),
      note: html("A line that ends \"Its login page is too slow to load right now, and PrismCast will try again later.\" isn't a stop...PrismCast tries again on ",
        "its own, and you can log in yourself if you'd rather not wait. If the page stays slow, the line changes to \"Its login page stayed too slow to load.\" ",
        "and the steps above apply."),
      related: [ "turn-on-automatic-login", "tv-everywhere-login", "automatic-login-exposure", "keeps-asking-to-log-in" ],
      title: "When automatic login stops"
    },

    // Where Chrome Executable Path holds the same choice follows the steps, ahead of the note, since a piece's note closes it.
    "cannot-find-chrome": {

      body: html("<p>PrismCast plays every channel in Google Chrome, so when it can't find Chrome it stops before its web page comes up...there's no page to fix ",
        "it from. You tell it where Chrome is when you start it instead.</p>",
        steps(
          html("In a terminal, type <code>prismcast --console</code> and press Enter. PrismCast prints what it's doing on screen instead of to its log file. If ",
            "it can't find Chrome, you'll see \"No Chrome installation found. Set CHROME_BIN environment variable.\""),
          html("No Chrome on this machine? Install the current release of Google Chrome, then start PrismCast again."),
          html("Chrome installed somewhere PrismCast doesn't look? Start PrismCast with <code>CHROME_BIN</code> (a setting you give PrismCast as it starts) set ",
            "to the full path of Chrome's program. For Chrome in the Applications folder inside your home folder on a Mac:<br>",
            "<code>CHROME_BIN=\"$HOME/Applications/Google Chrome.app/Contents/MacOS/Google Chrome\" prismcast</code>"),
          html("On Windows, in PowerShell, type <code>$env:CHROME_BIN = \"&lt;full path to chrome.exe&gt;\"</code>, press Enter, then type ",
            "<code>prismcast</code>."),
          html("Running PrismCast as a service? Set <code>CHROME_BIN</code> the same way, then run <code>prismcast service install --force</code> in place of ",
            "<code>prismcast</code>.")),
        "<p>Check the path twice. A path with nothing at it gives a different error...it says the browser was not found at that path.</p>",
        "<p>PrismCast looks where Chrome's installer puts it: the Applications folder on a Mac, <code>/usr/bin</code> on Linux, and Program Files on Windows, ",
        "along with a Chrome installed for your Windows account alone. Using Docker? The image brings its own Chrome, so this doesn't come up.</p>",
        "<p><strong>Chrome Executable Path</strong>, under <strong>Settings &rarr; General</strong>, in <strong>Chrome</strong>, holds the same choice and ",
        "takes effect after a restart. While <code>CHROME_BIN</code> is set, it wins over that setting, and the page won't let you change the setting.</p>"),
      note: html("The service is installed with the <code>CHROME_BIN</code> you gave it. If an upgrade moves PrismCast or Node.js, <code>prismcast service ",
        "start</code> and <code>prismcast service restart</code> rebuild the service with the <code>CHROME_BIN</code> it was installed with."),
      related: [ "what-you-need", "run-as-service", "read-the-logs" ],
      title: "PrismCast won't start because it can't find Chrome"
    },

    "channel-not-found": {

      body: html("<p>On a live TV service with a guide, PrismCast finds a channel by its <strong>Channel Selector</strong>, a name or a code. If that doesn't ",
        "match what the service's guide calls the channel, the tune can't find it...or lands on a different one.</p>",
        steps(
          html("Open <strong>Logs</strong> and look for a line that starts <code>Channel \"</code> and says the channel was \"not found in\" the service's ",
            "guide. It ends with names from that guide...the ones no predefined channel already uses, or every name on HBO Max, Discovery Networks and Fox One. ",
            "When there are no names to list, there's no line."),
          html("If your channel is in that list, that's the name to use. Some services list the name you see on screen, others a code."),
          html("Put that name in the channel's <strong>Channel Selector</strong>...Find a channel selector shows where. It works on a predefined channel too: ",
            "your change is saved over the builtin value, and you can reset it.")),
        "<p>If the wrong channel plays, there's no such line. The selector matched a different channel, so make it more exact...Find a channel selector shows ",
        "what each kind of site matches on.</p>"),
      related: [ "find-a-channel-selector", "add-your-own-channel", "read-the-logs" ],
      title: "A channel isn't found, or the wrong channel plays"
    },

    "chrome-offline": {

      body: html("<p>PrismCast's Chrome isn't running...it closed, crashed or couldn't start. Any stream that was playing ended with it, and <strong>Log ",
        "in</strong> can't open a window until Chrome is back - it answers \"Chrome is not connected.\"</p>",
        steps(
          html("Tune any channel. PrismCast starts Chrome again when a tune needs it. If that tune fails, give it a minute and tune again."),
          html("Still offline? Restart PrismCast. As a service, type <code>prismcast service restart</code>. In a terminal, press Ctrl-C and start it again."),
          html("Still offline after that? Open <strong>Logs</strong> and find \"Chrome disconnected unexpectedly. All active streams will be terminated.\" That ",
            "line marks the moment Chrome went away...the lines before it show what PrismCast was doing."))),
      related: [ "all-tuners-in-use", "run-as-service", "read-the-logs" ],
      title: "PrismCast's page says Chrome offline"
    },

    // The services whose every tune is slow are read from the providers, so the title, the list and its count follow them.
    "every-tune-slow": {

      body: html("<p>Expect 15 to 30 seconds for every tune on these ", escapeHtml(COUNT_WORDS[slow.length - 2] ?? String(slow.length)), ". Their web players ",
        "are slow to start - a limit of the players, not PrismCast. Each tune loads the whole player again, so the shortcut later tunes take on other services ",
        "doesn't help here.</p>"),
      related: [ "first-tune-slow", "tune-times", "rank-services" ],
      title: "Every tune on " + NAME_LISTS.or.format(slow) + " is slow"
    },

    "first-tune-slow": {

      body: html("<p>That's expected on a live TV service with a guide. The first time you tune a channel there, PrismCast searches the service's guide for ",
        "it...after that, it remembers where the channel is, and later tunes skip the search.</p>",
        "<p>PrismCast also reads the guides of the services you use in the background, so even a first tune can often skip the search. Recordings in Channels ",
        "DVR rarely wait on any of this...How long a tune takes explains the head start they get.</p>"),
      related: [ "tune-times", "every-tune-slow" ],
      title: "The first tune of a channel is slow"
    },

    "home-network-only": {

      body: html("<p>Some channels on Xfinity Stream and Cox Contour TV play only on the home network tied to your account. When PrismCast runs on another ",
        "network, the tune fails, and the log says why in a line that names \"the account's home network\".</p>",
        steps(
          html("Run PrismCast on a machine on that home network."),
          html("Or let the channel come from another of your services...Rank your services and Give a channel its own sources show how. If the channel already ",
            "has another source on your list, PrismCast falls back to it on its own."))),
      note: html("Logging in again doesn't help. The service checks the network you're on, not your login."),
      related: [ "rank-services", "give-a-channel-sources" ],
      title: "A channel only plays on my home network"
    },

    "keeps-asking-to-log-in": {

      body: html("<p>Services log you out on their end from time to time...PrismCast can't stop that, though it renews Fios TV's login while it runs. It ",
        "notices when a tune or a guide read lands on a login page, and its login alert names the service: \"needs you to log in.\", or \"needs you to finish ",
        "logging in.\" when the page asks for something besides a login.</p>",
        steps(
          html("Click <strong>Log in</strong> on the alert. It's on the <strong>Overview</strong>, and behind the \"1 service needs login\" button at the top of ",
            "every tab."),
          html("Log in in PrismCast's Chrome window. When Chrome offers to save the password, save it."),
          html("Click <strong>Done</strong>. PrismCast checks the login and pops up the result...\"You're logged in to\" the service when it took."),
          html("Tired of doing this by hand? If the service has an <strong>Automatic login</strong> switch on <strong>Channels &rarr; Services</strong>, turn ",
            "it on and PrismCast logs back in on its own next time. For channel websites, the switch is <strong>Automatic TV Everywhere login</strong>. Read ",
            "What automatic login exposes first."))),
      note: html("Each channel website, CNN.com for one, keeps its own link to your TV provider. Logging in on one doesn't carry over to the others, so each ",
        "one asks on its own."),
      related: [ "log-in-to-a-service", "turn-on-automatic-login", "automatic-login-exposure", "automatic-login-stops", "known-limitations" ],
      title: "A service keeps asking me to log in"
    },

    "known-limitations": {

      body: bullets(
        html("<strong>A capture tops out at what the channel delivers and your Quality Preset.</strong> No HDR, Dolby Vision, surround sound or closed ",
          "captions come through a capture...What a capture can and cannot deliver has the whole list."),
        html("<strong>Bitrate is a ceiling in variable mode.</strong> Under the default <strong>Video Bitrate Mode</strong>, variable, a calm picture uses far ",
          "less than your <strong>Video Bitrate</strong> and a busy one fills it. Constant mode holds the rate, and Chrome offers it only with a hardware ",
          "encoder on Linux or Windows."),
        html("<strong>Chrome wears down over long runs.</strong> Its encoder can drop frames after many hours, so once Chrome has run six hours, PrismCast ",
          "restarts it the next time nothing has streamed for five minutes."),
        html("<strong>Windows virtualization can break capture.</strong> Hyper-V, WSL and Docker Desktop can get in the way of Chrome's capture, and Docker ",
          "Desktop gives Chrome no graphics acceleration on Windows, so run PrismCast directly on Windows. If capture fails on a machine with Hyper-V turned ",
          "on, turning Hyper-V off is the known fix."),
        html("<strong>Fios TV lists only the channels you can play.</strong> Channels your subscription doesn't include, or that Verizon makes unavailable to ",
          "you, stay out of the list."),
        html("<strong>Fios TV's login needs PrismCast running.</strong> The login lasts at most 30 minutes without one of its pages open, so PrismCast renews ",
          "it while it runs. A short restart keeps it...after a longer time off, you log in again.")),
      related: [ "capture-limits", "choose-a-quality-preset", "platform-notes", "keeps-asking-to-log-in" ],
      title: "Known limitations"
    },

    "macos-blocks-node": {

      body: html("<p>macOS asks before it lets Node.js (the program PrismCast runs on) do two things PrismCast needs...manage other apps, and reach your local ",
        "network. If either one is off, PrismCast can't do its job, so turn them on.</p>",
        steps(
          html("Open <strong>System Settings</strong> and click <strong>Privacy &amp; Security</strong>."),
          html("Click <strong>App Management</strong> and allow Node.js."),
          html("Click <strong>Local Network</strong> and allow Node.js."))),
      related: [ "what-you-need", "run-as-service", "platform-notes" ],
      title: "macOS blocks Node.js"
    },

    "no-login-window": {

      body: html("<p>PrismCast says \"Chrome window opened. Finish logging in.\" and you see no window? It opened on the machine PrismCast runs on, not on the one ",
        "you're looking at PrismCast's page from. On a server, in Docker, or on a machine with no monitor, you won't see it until you reach that machine's ",
        "screen.</p>",
        steps(
          html("Go to the machine PrismCast runs on, or reach its screen with screen sharing (a way to see and use another computer's screen from ",
            "yours)...Displays, headless servers and remote access shows how, Docker included."),
          html("Log in in the Chrome window there."),
          html("Come back to PrismCast's page and click <strong>Done</strong>."))),
      related: [ "log-in-to-a-service", "displays-and-remote-access", "windows-without-monitor" ],
      title: "I click Log in and no Chrome window opens"
    },

    "plex-cannot-play": {

      body: html("<p>Plex finds PrismCast on port 5004 and plays every channel from PrismCast's web port, 5589. If Plex can reach only the first, you get a full ",
        "channel list that won't play. Let Plex reach port 5589 on the machine PrismCast runs on as well...Add PrismCast to Plex has the rest.</p>"),
      related: ["add-to-plex"],
      title: "Plex lists my channels but can't play them"
    },

    "port-in-use": {

      body: html("<p>PrismCast serves its web page and every stream from one port (a numbered door other programs connect to), 5589 unless you changed it. If ",
        "another program already holds that port, PrismCast stops as it starts.</p>",
        steps(
          html("In a terminal, type <code>prismcast --console</code> and press Enter. A port problem reads \"Cannot start PrismCast: port 5589 on 0.0.0.0 is ",
            "already in use. Stop the conflicting service or choose a different port.\""),
          html("See \"Error: another PrismCast instance is already running\" instead? The other program is PrismCast itself...most likely its service. Open its ",
            "page, or run <code>prismcast service stop</code> before you start another one."),
          html("Otherwise, quit the other program, then start PrismCast again. The other program can be another PrismCast that uses a different data folder."),
          html("Want to keep the other program? Start PrismCast on a different port with <code>prismcast --port 5600</code>, then open its page and save that ",
            "number as <strong>Port</strong>, under <strong>Settings &rarr; General</strong>, in <strong>Network</strong>. Saved there, it holds for the ",
            "service too...unless the service was installed with <code>PORT</code> set, which wins over the saved number."))),
      note: html("A new port changes the address your players use. Update the playlist URL in Channels DVR, and let Plex reach the new port...Plex plays its ",
        "channels from it."),
      related: [ "add-to-channels-dvr", "add-to-plex", "run-as-service" ],
      title: "PrismCast won't start because another program is using its port"
    },

    "whos-watching": {

      body: html("<p>When Disney+, HBO Max, Hulu, Paramount+ or Sling TV asks who's watching, PrismCast picks the first profile on your account and carries on. ",
        "If that profile is locked, or the screen won't clear, the tune stops there, and the log says the service's \"profile selection screen stayed open after ",
        "its first profile was chosen.\"</p>",
        steps(
          html("In your account on the service, make an unlocked profile the first one."),
          html("Or click the login icon on any of that service's channels in the channel table, click <strong>Log in again</strong> beside the service (it ",
            "reads <strong>Log in</strong> when PrismCast holds no confirmed login for it), choose another profile in PrismCast's Chrome window, and click ",
            "<strong>Done</strong>."))),
      related: ["log-in-to-a-service"],
      title: "A tune stops at a \"Who's watching?\" screen"
    },

    "windows-without-monitor": {

      body: html("<p>On a Windows machine with no monitor, if Chrome's window doesn't open or channels won't play, add a stand-in display...a virtual display ",
        "driver (software that acts as a monitor) or an HDMI dummy plug (a small plug that acts as one).</p>"),
      related: [ "what-you-need", "displays-and-remote-access", "no-login-window" ],
      title: "Channels won't play on a Windows machine with no monitor"
    }
  };
}
