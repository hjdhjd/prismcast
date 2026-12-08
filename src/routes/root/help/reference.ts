/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * reference.ts: Help's Reference section: the facts to look up.
 */

import { NAME_LISTS, bullets, readTuneServices, table } from "./piece.ts";
import { escapeHtml, html } from "../../../utils/index.ts";
import { HARDWARE_ACCELERATION_GLYPH } from "../../../streaming/codec.shared.ts";
import type { HelpPiece } from "./piece.ts";
import type { HelpPiecesOf } from "./outline.shared.ts";
import { generateProfileGroups } from "../../config/channels/table.ts";
import { getProfiles } from "../../../config/profiles/profiles.ts";

/**
 * Writes the Reference section's pieces.
 * @returns Each piece, by its id.
 */
export function referencePieces(): Readonly<Record<HelpPiecesOf<"reference">, HelpPiece>> {

  const { guide, slow } = readTuneServices();

  return {

    "automatic-login-exposure": {

      body: html("<p>Automatic login uses the logins Chrome has saved, and it acts on login pages for you. Here's what it does on your behalf, and what turning ",
        "it on opens up. Both switches are off until you turn them on.</p>",
        table([ "Where", "What PrismCast does for you" ], [
          [ html("A service whose <strong>Automatic login</strong> switch is on - HBO Max, Cox Contour TV, DirecTV Stream, Disney+, Hulu, Paramount+, Sling TV ",
            "or Xfinity Stream"), html("Puts in the login Chrome saved and clicks to log in, once. It tries again later only when the service's login page was ",
            "too slow to load. If the form has a box for agreeing to the service's terms, it ticks that box and leaves every other box alone.") ],
          [ html("HBO Max"), html("Agrees to its terms when it asks before you log in.") ],
          [ html("Xfinity Stream"), html("Also ticks Xfinity's \"Keep me signed in\" box.") ],
          [ html("Disney+"), html("Chooses to log in with a password where Disney+ offers other ways.") ],
          [ html("Hulu"), html("Closes a popup that covers the login.") ]
        ]),
        "<p>On a channel website, Fox One or Discovery Networks, with <strong>Automatic TV Everywhere login</strong> on, PrismCast links the site to your TV ",
        "provider. One switch covers every channel website, and Fox One and Discovery Networks each have their own. Here's what it does there:</p>",
        bullets(
          html("Clicks the site's TV provider button and picks a service you're logged in to, in the order of your list. It remembers which service linked each ",
            "site and tries that one first next time."),
          html("Sends no password...the only thing it ever types is your TV provider's name, into the site's search box."),
          html("Agrees to a terms prompt the way you would, and declines a cookie banner it recognizes. A second terms prompt over the TV provider button stops ",
            "it at once. It waits briefly for anything else in the way to clear, and stops if it doesn't."),
          html("Answers the site's question whether a service is your TV provider...Yes for the one it's linking, No where the site names another."),
          html("If the site sends it to a service's own login page, it checks that service's login and tries your next service. It stops wherever the site's ",
            "own page asks for a password or email."),
          html("On Google's pages, when it links through YouTube TV, it chooses your Google account when Google shows only one, and continues past Google's ",
            "request to share it with the site."),
          html("About once a day, while nothing is playing, it checks the channel websites it has linked and links them again where a link dropped."),
          html("When it can't finish linking a site, it tries again on its own while nothing is playing...an hour later, then six hours later, then once a day, ",
            "and soon after you update PrismCast, once nothing has streamed for five minutes, until the site is linked or you log in to it yourself. Each try ",
            "goes through every service you're logged in to again. Those tries need a service you're logged in to, no login open and Chrome running...if a try ",
            "finds otherwise, they stop until PrismCast finds one of your services logged in again or a tune finds the site asking.")),
        "<p>Your saved logins live in PrismCast's Chrome profile folder - <code>chromedata</code>, inside PrismCast's data folder unless you moved it - under ",
        "Chrome's basic protection. Any backup or copy of that folder carries them...a Docker volume included.</p>",
        "<p>Disney+, Hulu, DirecTV Stream and Xfinity Stream are different. Chrome doesn't fill their login pages on its own, so PrismCast asks Chrome for the ",
        "saved login...and the permission Chrome needs to answer that ask covers every site, not just those four. While automatic login is on for any of the ",
        "four, any script on a page of any site whose login Chrome saved - third-party scripts included - can ask Chrome for that login without a prompt.</p>",
        "<p>Turning automatic login on for one of the four takes effect at once if the running Chrome started with any of them on, and otherwise the next time ",
        "Chrome restarts...PrismCast restarts Chrome once nothing has streamed for five minutes. Turning it off stops PrismCast's attempts at once. A switch on a ",
        "service you've left off your list does nothing until you add the service.</p>"),
      note: html("Turning it off doesn't end that exposure right away. Pages keep getting logins without a prompt until Chrome's next restart after automatic ",
        "login is off for all four...and that restart also takes back the same permission if you'd given it to Chrome yourself."),
      related: [ "turn-on-automatic-login", "tv-everywhere-login", "automatic-login-stops", "backup-contents" ],
      title: "What automatic login exposes"
    },

    "backup-contents": {

      body: html("<p>PrismCast keeps its settings, channels and logins in one folder, its data folder...<code>.prismcast</code> in your home folder unless you ",
        "chose another place for it. With Docker, it's the container's volume.</p>",
        table([ "In the data folder", "What it holds", "Comes along in" ], [
          [ html("<code>config.json</code>"), html("Your settings, plus your list of services with its anchors, the automatic login switches, the predefined ",
            "channels you turned off, and the table's columns and sort"), html("<strong>Download Settings</strong>") ],
          [ html("<code>channels.json</code>"), html("The channels you added, your changes to predefined channels, and each channel's source order, switches and ",
            "anchors"), html("<strong>Download Channels</strong>") ],
          [ html("<code>profiles.json</code>"), html("Your custom profiles, and the sites you've pointed at a profile"), html("Neither...<strong>Export</strong> ",
            "on <strong>Channels &rarr; Custom Profiles</strong> carries your custom profiles and the sites that use them") ],
          [ html("<code>chromedata</code> (a folder, here unless you moved it)"), html("Chrome's profile: your logins and the passwords Chrome saved"),
            html("Neither") ],
          [ html("<code>health.json</code>"), html("Each channel's health and login state, the resolution each channel has delivered, and automatic login's ",
            "records"), html("Neither") ]
        ]),
        "<p>Both downloads are on <strong>Settings &rarr; Backup</strong>. A copy of the whole data folder carries everything in the table, as long as you ",
        "haven't moved Chrome's profile out of it.</p>",
        "<p><strong>Import Settings</strong> applies a file at once, except the settings marked <strong>Restart</strong>, which wait for PrismCast to restart, ",
        "and the ones marked <strong>Next stream</strong>, which apply to the next stream that starts. A setting the file doesn't hold goes back to its ",
        "default. <strong>Import Channels</strong> replaces all your channels, and their source orders when the file holds them.</p>"),
      note: html("Move with the two downloads alone and you'll log in again to each service on the new machine. Automatic login's records start fresh, and each ",
        "channel's health and resolution come back as channels are tuned."),
      related: [ "back-up-or-move", "automatic-login-exposure", "share-service-packs" ],
      title: "What a backup holds"
    },

    "capture-limits": {

      body: html("<p>A capture records what Chrome plays, as it plays it...so it's as good as the site, up to your <strong>Quality Preset</strong>, and never ",
        "better.</p>",
        table([ "You get", "From a capture" ], [
          [ html("Picture"), html("As sharp as the channel delivers, up to your <strong>Quality Preset</strong> - 480p up to 4K. The video is H.264 (a common ",
            "video format), or HEVC (a newer one) where your graphics chip can encode it.") ],
          [ html("Sound"), html("AAC stereo") ],
          [ html("Frame rate"), html("Up to your <strong>Frame Rate</strong> setting, 60 by default. PrismCast records the frames Chrome delivers from the ",
            "page...usually the rate the channel plays at, so a channel that plays at 30 mostly records at 30.") ],
          [ html("HDR or Dolby Vision"), html("No") ],
          [ html("Surround sound"), html("No...stereo only") ],
          [ html("Closed captions"), html("No") ]
        ]),
        "<p>A capture matches what the channel delivers, so a 720p channel records at 720p under a 1080p preset rather than being stretched. A channel ",
        "PrismCast hasn't tuned before captures at the preset the first time. Turn on <strong>Always Capture at Preset</strong> to capture every channel at the ",
        "preset's size.</p>",
        "<p>A capture is encoded once, and PrismCast sends it on as is. For Plex it's repackaged into the format Plex reads (MPEG-TS), with nothing encoded ",
        "again.</p>",
        "<p>Where a site sends its video as a stream with no copy protection (DRM), PrismCast can skip the capture and pass the site's own stream along, at the ",
        "highest quality the site offers. A few of those channels still reach Plex as a capture, where the site keeps its sound in a separate stream.</p>",
        "<p>To see what you're getting, look at a playing channel on the <strong>Overview</strong>. <strong>Native</strong> marks the site's own stream, and ",
        escapeHtml(HARDWARE_ACCELERATION_GLYPH), " in front of the video format marks a capture your graphics chip encodes (hardware acceleration).</p>"),
      note: html("A capture is no stand-in for a channel's own HDR, Dolby Vision or surround sound...PrismCast is built for channels you can't get any other ",
        "way."),
      related: [ "choose-a-quality-preset", "displays-and-remote-access", "platform-notes", "known-limitations" ],
      title: "What a capture can and cannot deliver"
    },

    "displays-and-remote-access": {

      body: html("<p>Chrome runs in a real window, so it needs a display to open on...and when you log in to a service, you need to see that window.</p>",
        table([ "PrismCast runs on", "The display Chrome uses", "How you reach Chrome's window" ], [
          [ html("A Mac"), html("It works with no monitor attached."), html("Screen Sharing (part of macOS) or VNC (a screen-sharing app)") ],
          [ html("Linux"), html("With no monitor, it needs a virtual display (software that acts as a monitor)."), html("VNC") ],
          [ html("Windows"), html("With no monitor, it will likely need a stand-in display...What you need names the two kinds."), html("VNC") ],
          [ html("Docker"), html("The image brings its own display."), html("Your web browser, at <code>http://&lt;your-prismcast-host&gt;:6080/vnc.html</code> ",
            "(noVNC, screen sharing in a browser tab), or a VNC app at <code>&lt;your-prismcast-host&gt;:5900</code>") ]
        ]),
        "<p>The size of that display doesn't matter.</p>",
        "<p>While a channel plays, Chrome's window stays minimized and has no part in the recording. PrismCast never brings it forward or changes its tab, ",
        "except when you log in...the window comes on screen for the login and goes back down once you're done. When PrismCast reads a service's guide, it opens ",
        "a tab in the background of the same window and closes it when it's finished. If you restore the window yourself and click a tab that's capturing, that ",
        "recording shows the window's own view for a moment - clipped, if the window is smaller than your preset - until PrismCast takes the capture back.</p>"),
      note: html("The Docker image's screen sharing has no password unless you give the container one...without it, anyone who can reach port 5900 or 6080 can ",
        "see and use Chrome, logins and all. To set one, pass <code>NOVNC_PASSWORD</code> to the container: <code>-e NOVNC_PASSWORD=&lt;a password&gt;</code> ",
        "with <code>docker run</code>, or a <code>NOVNC_PASSWORD=&lt;a password&gt;</code> line in the <code>.env</code> file beside ",
        "<code>prismcast.yaml</code>."),
      related: [ "log-in-to-a-service", "choose-services", "what-you-need", "platform-notes" ],
      title: "Displays, headless servers and remote access"
    },

    "platform-notes": {

      body: html("<p>What differs from one system to the next, for running PrismCast and for Chrome's hardware acceleration (encoding video on the graphics chip ",
        "instead of the CPU).</p>",
        table([ "System", "What to know" ], [
          [ html("Every system"), html("<code>prismcast service install</code> needs no administrator rights. It saves any PrismCast environment variable set in ",
            "that terminal into the service...to change one, set it and run <code>prismcast service install --force</code>. If an upgrade moves PrismCast or ",
            "Node.js, <code>prismcast service start</code> and <code>prismcast service restart</code> rebuild the service and keep every variable it saved.") ],
          [ html("macOS"), html("The service is a launchd agent in <code>~/Library/LaunchAgents</code>. Chrome encodes on the Mac's graphics chip on its ",
            "own.") ],
          [ html("Linux"), html("The service is a systemd user unit, <code>prismcast.service</code> in <code>~/.config/systemd/user</code>, so it runs with your ",
            "login. Its output goes to the journal: <code>journalctl --user -u prismcast</code>.") ],
          [ html("Windows"), html("The service is a Task Scheduler task that starts when you log in to Windows and runs inside your Windows session. Install ",
            "PrismCast directly rather than running the Docker image in Docker Desktop - Known limitations says why.") ],
          [ html("Docker"), html("The image is for computers with Intel processors. To encode on an Intel graphics chip with Quick Sync (Intel's video engine), ",
            "pass the chip in: uncomment the <code>devices:</code> lines in <code>prismcast.yaml</code>, or add <code>--device /dev/dri:/dev/dri</code> to ",
            "<code>docker run</code>. The container finds it and sets up VA-API (the Linux interface Chrome reaches it through) on its own. For an Intel chip ",
            "older than Skylake (Gen 9), set <code>LIBVA_DRIVER_NAME=i965</code>. With no chip passed in, the container encodes in software.") ],
          [ html("Docker with Plex"), html("Plex's search for tuners doesn't cross Docker's default bridge network, so enter the address in Plex yourself or run ",
            "the container with host networking. If you change a port, set the container's port to the host's number too - <code>PORT</code> with ",
            "<code>HOST_PORT</code>, <code>HDHR_PORT</code> with <code>HOST_HDHR_PORT</code>. PrismCast hands Plex addresses that carry its own port, so a ",
            "host port that differs breaks them.") ]
        ]),
        "<p>For Chrome's own account of its graphics chip, have PrismCast stream Chrome's <code>chrome://gpu</code> page to a client that plays HLS: ",
        "<code>http://&lt;your-prismcast-host&gt;:5589/play?url=chrome://gpu&amp;profile=staticPage</code>.</p>"),
      note: html("PrismCast needs FFmpeg (the video tool behind its Plex streams and its startup picture, and the one that encodes the sound of every ",
        "capture where Chrome has no AAC encoder, as on Linux) and won't start without it. It looks for Channels ",
        "DVR's own copy first, then the copy installed with PrismCast, then your system's PATH. If none turns up, the log says \"FFmpeg is not available.\" and ",
        "why, and PrismCast exits...install FFmpeg in your PATH and start PrismCast again."),
      related: [ "run-as-service", "add-to-plex", "macos-blocks-node", "known-limitations", "displays-and-remote-access" ],
      title: "Platform notes"
    },

    // The list is the channel form's own profile reference, rendered from the same source.
    "profile-list": {

      body: html("<p>A profile tells PrismCast how a site's player works...where the video is, how to start it, and on a site with many channels, how to pick ",
        "the one you want. You rarely choose one yourself: <strong>Autodetect (Recommended)</strong> uses the right profile for every site PrismCast knows. When ",
        "a channel of your own won't play, or its video doesn't fill the picture, try another profile from this list.</p>",
        "<p>The profiles come in groups, and a Multi-Channel profile also needs a <strong>Channel Selector</strong> to say which channel to tune. That group ",
        "includes how to find the value for each kind of site.</p>",
        generateProfileGroups(getProfiles())),
      note: html("The same list opens from the channel form...click <strong>View profile reference</strong> under <strong>Profile</strong> when you add a ",
        "channel or edit a source of your own."),
      related: [ "add-your-own-channel", "find-a-channel-selector", "build-a-profile" ],
      title: "Profile reference"
    },

    // The services in the guide services' row and in the slow players' row and sentence are read from the providers, Fox One keeping its own row.
    "tune-times": {

      body: html("<p>Most channels start playing in 3 to 10 seconds...how long depends on where the channel comes from.</p>",
        table([ "The channel comes from", "First tune", "Later tunes" ], [
          [ html("Its own website, where the video starts as soon as the page opens (NBC or Paramount+, for example)"), html("About 3 to 5 seconds"),
            html("The same") ],
          [ html("A live TV service with a guide - ", escapeHtml(NAME_LISTS.or.format(guide))), html("About 5 to 10 seconds"), html("About 3 to 5 seconds") ],
          [ html("Fox One"), html("About 5 to 10 seconds"), html("The same") ],
          [ escapeHtml(NAME_LISTS.or.format(slow)), html("15 to 30 seconds"), html("15 to 30 seconds") ]
        ]),
        "<p>A first tune on a guide service takes longer because PrismCast has to find the channel in that service's guide. It remembers where it found it, so ",
        "later tunes go straight there. It also reads the guides of the services you use ahead of time...after Chrome starts, after you log in, about every six ",
        "hours while nothing is playing, and as soon as you add a service to your list. So even a first tune often skips the search.</p>",
        "<p>Fox One goes through its guide on every tune, so its later tunes are no faster. The exception is your local FOX station: if PrismCast hasn't read ",
        "Fox One's channels yet, its first tune reads them too. ", escapeHtml(NAME_LISTS.and.format(slow)), " load their whole player on every tune - that's ",
        "their web player's limit, not PrismCast's.</p>",
        "<p>When the last viewer stops watching, the channel keeps playing for 30 seconds. Switch back within that and it's there at once...no new tune. That's ",
        "<strong>Stop Idle Stream After</strong>, under <strong>Settings &rarr; Advanced</strong>, in <strong>HLS output</strong>. DirecTV Stream plays one ",
        "stream at a time, so tuning another of its channels ends the idle one sooner.</p>",
        "<p>Channels DVR recordings rarely wait on a tune. When a recording is about to start on a channel Channels DVR takes from PrismCast first, PrismCast ",
        "starts tuning it 30 seconds early, so the channel is already playing when the recording starts.</p>"),
      note: html("That head start comes from Channels DVR's recording schedule, so Plex recordings don't get it. A Plex recording starts with a normal tune."),
      related: [ "first-tune-slow", "add-to-channels-dvr", "capture-limits" ],
      title: "How long a tune takes"
    }
  };
}
