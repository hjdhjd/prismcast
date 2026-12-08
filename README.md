<SPAN ALIGN="CENTER" STYLE="text-align:center">
<DIV ALIGN="CENTER" STYLE="text-align:center">

[![PrismCast: Browser-based live TV capture for Channels DVR](https://raw.githubusercontent.com/hjdhjd/prismcast/main/prismcast.svg)](https://github.com/hjdhjd/prismcast)

# PrismCast

[![Downloads](https://img.shields.io/npm/dt/prismcast?color=636382&logo=icloud&logoColor=%23FFFFFF&style=for-the-badge)](https://www.npmjs.com/package/prismcast)
[![Version](https://img.shields.io/npm/v/prismcast?color=636382&label=PrismCast&logo=data:image/svg+xml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHdpZHRoPSIxMDAwIiBoZWlnaHQ9IjEwMDAiIHZpZXdCb3g9IjAgMCAxMDAwIDEwMDAiPjxnIGZpbGw9IiNmZmYiPjxwYXRoIGQ9Ik0zODYgMjIwYy0xOCA2LTIyIDExLTQ2IDU1bC0xMSAxOS01NSA5OS00NCA4MS0xNSAyNi05IDE3LTUgOC0zMyA2MS02NCAxMTdjLTQgOS00IDI5IDAgMzdsNCA3YzYgMTQgMjQgMjggNDEgMzEgMTAgMiA1MzIgMiA1NDAgMCAzOS0xMCA1My00NyAzMi04NmExNTE0IDE1MTQgMCAwIDAtNjgtMTEzIDU1NyA1NTcgMCAwIDAtNzMtMTRsLTM2LTYtMTctMi0xNC0yLTE0LTItMTQtMi0yMS0zYy0zNy01LTQ4IDExLTE1IDIxbDI0IDcgMzIgOSA0MSA5IDEzIDMgMTIgMiA1NiAxNGMzIDEgNCAzIDExIDE1bDMzIDU3cTI2IDM5IDEwIDUwYy02IDItMjc5IDQtMjgyIDItMy0zLTEtNDc1IDItNDc4cTQtMyA3IDJsMyA2YTU3NiA1NzYgMCAwIDEgMzkgNjNsMjkgNTBjMTYgMjggMjIgMzIgMzkgMjRxMTgtNyAxMS0yMWwtNTMtOTAtNS03LTUtOS03LTEyYy0yMC0zNi00Ny01Mi03My00NW0tMjYgMjYyYy0xIDEzOS0xIDE0MC00IDE0MGwtNCAxLTc4IDM2LTIxIDEwLTI0IDExLTc3IDM0Yy00IDAgMi0xMiAyMS00N2wxMy0yMyAxMC0xOCA0MS03OCAzOS03MSA2LTEwIDYtMTEgNy0xMyA3LTEyIDYtMTIgMTItMjEgMzAtNTZjOS0xNiA4LTE2IDktNXptMCAyMTRjMCA0NSAyIDQxLTE2IDQxLTMzIDItMTUzIDItMTUzIDBsNS0zIDE0LTYgMTYtNyA1OS0yNiAyMS05IDQwLTE4YzE0LTcgMTMtOSAxNCAyOG00MzctNDM0cS0yMyAxMC04IDMzYTM0NyAzNDcgMCAwIDEgNTYgMTE3bDMgMTAgNCAyNGMxMSA1MyA1IDExOC0xNCAxNjZxLTExIDI0IDYgMzFjMjQgMTIgNDAtMTMgNTItODZhMzgxIDM4MSAwIDAgMC0xMC0xNTRjLTEyLTQ3LTM0LTk3LTU3LTEyOHEtMTYtMTktMzItMTNtLTc4IDYzcS0yMCA3IDMgNDJhMjUwIDI1MCAwIDAgMSAzMSAyMTJjLTQgMTIgNiAyNSAyMSAyNyAxNyAxIDI3LTIwIDMyLTcyYTMyMSAzMjEgMCAwIDAtNDMtMTg2cS0yMS0zNS00NC0yMyIvPjxwYXRoIGQ9Ik02NTQgMzY3YTMzOSAzMzkgMCAwIDAtNDkgMjNsLTc5IDM3LTQyIDIwLTEzIDYtMzEgMTZjLTE2IDEwLTIgMzEgMTYgMjNsNTctMjIgMjItOCAxOC03IDgtMyAyMS05IDIwLTcgNi0zIDIyLTkgMTItNSAxOS03YzIxLTkgMjYtMTYgMTktMzJxLTctMTktMjYtMTNtMzYgMTA3LTQwIDctMTQgMi0xMyAzLTE5IDMtMzIgNi0xNSAyLTE1IDMtNTEgMTAtMTIgMmMtMTMgMi0xOCAxMC0xMSAxNSA0IDIgMjUgMyAzOSAybDMyLTJjNzctNCAxMzktNyAxNTAtOWw5LTJjMjEtMyAxOS00NC0yLTQzeiIvPjwvZz48L3N2Zz4=&style=for-the-badge)](https://www.npmjs.com/package/prismcast)
[![Channels DVR](https://img.shields.io/badge/Channels%20DVR-Ready-636382?logo=data:image/svg+xml;base64,PHN2ZyB3aWR0aD0iMjQxIiBoZWlnaHQ9IjE2NSIgdmlld0JveD0iMCAwIDI0MSAxNjUiIGZpbGw9Im5vbmUiIHhtbG5zPSJodHRwOi8vd3d3LnczLm9yZy8yMDAwL3N2ZyI+CjxnIGNsaXAtcGF0aD0idXJsKCNjbGlwMCkiPgo8cGF0aCBkPSJNNDYuMSAzNS4ySDcuOTAwMDJWMTQyLjVINDYuMVYzNS4yWiIgZmlsbD0iI0VEREE2RiIvPgo8cGF0aCBkPSJNNDYuMSAxNDJINy45MDAwMlYxNTYuOEg0Ni4xVjE0MloiIGZpbGw9IiM3NTkyQ0EiLz4KPHBhdGggZD0iTTg0LjEgMzUuMkg0NS45VjE0Mi41SDg0LjFWMzUuMloiIGZpbGw9IiNBNEM0NUUiLz4KPHBhdGggZD0iTTg0LjEgMTQySDQ1LjlWMTU2LjhIODQuMVYxNDJaIiBmaWxsPSIjNDg1MUEzIi8+CjxwYXRoIGQ9Ik0xMjIuMSAzNS4ySDgzLjlWMTQyLjVIMTIyLjFWMzUuMloiIGZpbGw9IiM2NUJCQzUiLz4KPHBhdGggZD0iTTEyMi4xIDE0Mkg4My45VjE1Ni44SDEyMi4xVjE0MloiIGZpbGw9IiNFNDZENjIiLz4KPHBhdGggZD0iTTE2MC4xIDM1LjJIMTIxLjlWMTQyLjVIMTYwLjFWMzUuMloiIGZpbGw9IiNDNjgzQTAiLz4KPHBhdGggZD0iTTE2MC4xIDE0MkgxMjEuOVYxNTYuOEgxNjAuMVYxNDJaIiBmaWxsPSIjNTQ0QTlFIi8+CjxwYXRoIGQ9Ik0xOTguMSAzNS4ySDE1OS45VjE0Mi41SDE5OC4xVjM1LjJaIiBmaWxsPSIjRTQ2RDYyIi8+CjxwYXRoIGQ9Ik0xOTguMSAxNDJIMTU5LjlWMTU2LjhIMTk4LjFWMTQyWiIgZmlsbD0iIzY1QkFDNCIvPgo8cGF0aCBkPSJNMjM2LjEgMzUuMkgxOTcuOVYxNDIuNUgyMzYuMVYzNS4yWiIgZmlsbD0iIzc1OTJDQSIvPgo8cGF0aCBkPSJNMjM2LjEgMTQySDE5Ny45VjE1Ni44SDIzNi4xVjE0MloiIGZpbGw9IiM2MDQyOUEiLz4KPHBhdGggZD0iTTIzNi45IDI3LjZIMTM1LjhDMTQyLjMgMjAuOCAxNTUuNiA2LjkgMTU3LjMgNUMxNTguNiAzLjUgMTU4LjIgMS45IDE1Ny4yIDAuODk5OTk3QzE1Ni4xIC0wLjEwMDAwMyAxNTQuMiAtMC41MDAwMDMgMTUzLjEgMC41OTk5OTdDMTUxLjkgMS44IDEyNy4xIDI0LjkgMTI0LjIgMjcuNkgxMTYuOUMxMTQgMjQuOSA4OS4xIDEuOCA4OCAwLjU5OTk5N0M4Ni45IC0wLjUwMDAwMyA4NSAtMC4xMDAwMDMgODMuOSAwLjg5OTk5N0M4Mi45IDEuOSA4Mi41IDMuNSA4My44IDQuOUM4NS41IDYuNyA5OC44IDIwLjcgMTA1LjMgMjcuNUg0QzEuOCAyNy41IDAgMjkuMyAwIDMxLjVWMTYwLjJDMCAxNjIuNCAxLjggMTY0LjIgNCAxNjQuMkgyMzYuOUMyMzkuMSAxNjQuMiAyNDAuOSAxNjIuNCAyNDAuOSAxNjAuMlYzMS42QzI0MC45IDI5LjQgMjM5LjEgMjcuNiAyMzYuOSAyNy42Wk0yMzIuOSAxNTYuM0g4VjM1LjZIMjMyLjlWMTU2LjNaIiBmaWxsPSJ3aGl0ZSIvPgo8L2c+CjxkZWZzPgo8Y2xpcFBhdGggaWQ9ImNsaXAwIj4KPHJlY3Qgd2lkdGg9IjI0MC45IiBoZWlnaHQ9IjE2NC4zIiBmaWxsPSJ3aGl0ZSIvPgo8L2NsaXBQYXRoPgo8L2RlZnM+Cjwvc3ZnPgo=&style=for-the-badge)](https://getchannels.com/)

## Browser-based live TV capture for [Channels DVR](https://getchannels.com) and [Plex](https://plex.tv).

</DIV>
</SPAN>

PrismCast captures live video from web-based TV streaming sites and delivers it as HLS streams for [Channels DVR](https://getchannels.com/) and as MPEG-TS streams for [Plex](https://www.plex.tv/) via builtin HDHomeRun emulation. It uses Google Chrome to navigate to streaming sites, captures the video output, and serves it on your network. Most channels require a cable or streaming TV subscription - log in once with your TV provider credentials and Chrome remembers your session for future use.

This project is inspired by and builds upon the excellent work of [Chrome Capture for Channels](https://github.com/fancybits/chrome-capture-for-channels) by the Channels DVR team. I'm grateful to them for creating the original foundation that made PrismCast possible.

The name PrismCast reflects what the project does: like a prism transforming light into a spectrum of colors, PrismCast takes video from diverse streaming sources and refracts it into a unified HLS format for your DVR.

## Features

### Channels and Streaming
- **11 builtin services** - Hulu, YouTube TV, Sling TV, Fox One, HBO Max, Discovery Networks, DirecTV Stream, Spectrum TV, Xfinity Stream, Cox Contour TV, and Fios TV with hundreds of preconfigured channels ready to stream. Just log in to your TV provider and you're ready to go.
- **Fios TV channels you can play** - Fios TV lists the channels you can play. Some channels carry restrictions, such as ones your subscription doesn't include or ones Verizon makes unavailable to you, and those stay out of the list.
- **Native HLS streaming** - For TV Everywhere sites that deliver non-DRMed streams, PrismCast automatically bypasses screen capture and consumes the stream directly — delivering full service quality with significantly lower CPU usage. This is especially valuable for Hulu + Live TV subscribers who can use their TVE credentials to stream channels like A&E, History, and many more at native quality through those networks' own sites. Also works with Fox One, Fox Sports, BET, C-SPAN, VH1, and others. DRM-protected services automatically fall back to screen capture.
- **User-defined service profiles** - Add support for any streaming site without waiting for a builtin update. A step-by-step builder wizard guides you through profile creation, and shareable service packs let you export and import complete service setups.
- **Custom channel support** - Easily add your own streaming sources through the web interface, from YouTube live streams to niche international channels. If a site plays video in Chrome, there's a good chance PrismCast can capture it.
- **Plex integration** - Builtin HDHomeRun emulation lets Plex discover PrismCast as a network tuner. Add it as a DVR source in Plex for live TV and recording.
- **Multiple concurrent streams** - Stream up to 10 channels simultaneously (configurable), perfect for recording multiple shows at once.
- **Session persistence** - Log in to your TV provider once and Chrome remembers your session across restarts. Fios TV's login lasts at most 30 minutes without one of its pages open, so PrismCast renews it while running. A short restart keeps it, and after a longer time off you log in again.
- **Quality presets** - Choose from 480p to 4K presets that cap the capture resolution. A capture matches the resolution its channel delivers, up to the preset, unless Always Capture at Preset is on. These presets influence the resolution that services deliver, though Chrome and the service ultimately determine the actual stream quality.

### Web Interface
- **Real-time dashboard** - Monitor all active streams with live health status, duration, memory usage, and (when recording via Channels DVR) the name of the show being recorded.
- **Channel health indicators** - Green/red status dots and login badges show at-a-glance which channels are working and which services are logged in.
- **Login alert** - When a service needs you to log in, PrismCast shows an alert at the top of its web page with a Log in button and a Dismiss button, and once
  you finish logging in it checks the login with a fresh read of its guide or its page and shows the result. Where automatic login stopped at a step it could not
  complete, the alert says why and only a channel website's row keeps its Dismiss button, and a line that automatic login could handle while its switch is off
  links to that switch on the Services tab.
- **Automatic login** - When a service's login lapses, PrismCast can log it back in on its own with the password Chrome saved for it, and it can sign you in to a
  channel website through your TV provider. Each is off until you turn on its switch on the Services tab, and it stops and asks you to log in at any step only a
  person can complete.
- **Channel management** - Add, edit, and delete custom channels directly in the browser. No config files to edit.
- **Live log viewer** - Stream server logs in real-time with level filtering, perfect for troubleshooting.
- **Configuration UI** - Adjust all settings through an intuitive web interface with instant validation.
- **Dark mode** - Automatic dark theme based on your system preferences.
- **Backup and restore** - Download your settings and channels for safekeeping, restore them anytime.
- **Works on a phone** - The web interface fits a phone's screen, with form labels above their fields and wide tables scrolling inside their own boxes.
- **Works as an app** - Add PrismCast to your Dock or Home Screen, and it opens in a window of its own in your theme's colors.

### Reliability
- **Intelligent playback recovery** - Issue-aware recovery system that chooses the right fix for different problems. Buffering issues get different treatment than paused playback.
- **Resolution degradation detection** - Monitors video quality and recovers automatically when a stream has dropped below the best resolution it has delivered and has gone five minutes without climbing back.
- **Predictive pretuning** - Reads the Channels DVR programming schedule and pre-tunes upcoming channels before recordings start, reducing tune latency to near zero.
- **Circuit breaker protection** - Streams that fail repeatedly are automatically terminated, preventing resource exhaustion.
- **Health monitoring** - Builtin `/health` endpoint for integration with monitoring systems.
- **Channel guide precaching** - PrismCast reads the channel guides of the services you use after Chrome starts and about every six hours while nothing is streaming, and at once when you pick a service, so even a first tune can skip the guide search.
- **Who's watching screens** - When a site asks who's watching, PrismCast picks the account's first profile and carries on. Make the profile you want PrismCast to use the first unlocked one in your account.

### Technical
- **Native HLS segmentation** - Builtin fMP4 segmenter with no external dependencies for segment generation.
- **In-browser encoding** - The capture extension encodes each tab inside Chrome through WebCodecs, H.264 or HEVC with AAC audio, using hardware encoding where Chrome offers it, and PrismCast muxes the encoded samples into fragmented MP4 itself. Where Chrome has no AAC encoder, as on Linux, FFmpeg also encodes the capture's audio, while Chrome still encodes the video.
- **Site profile system** - Data-driven configuration for handling different streaming sites. Profiles define how to find the video, handle iframes, manage multi-channel players, and more. Adding support for a new site often requires just a few lines of configuration.
- **Gracenote integration** - Channels can include station IDs for automatic guide data matching in Channels DVR.
- **MPEG-TS output** - In addition to HLS, PrismCast serves MPEG-TS streams for HDHomeRun-compatible clients. FFmpeg remuxes fMP4 to MPEG-TS with codec copy (no transcoding).
- **Modern codebase** - Clean TypeScript with ESM modules, full type safety, and comprehensive documentation.

## Requirements

You can run PrismCast one of two ways:

- **The Docker image**, which comes with its own Chrome, Node.js and virtual display. It lives on GitHub's container registry...`ghcr.io/hjdhjd/prismcast`. The
  image is for computers with Intel processors.
- **A computer running macOS, Linux or Windows**, with a Node.js release that's still in long-term support (22.20 or later) and the current release of Google
  Chrome.

Older Node.js releases, older Chrome releases and Chromium aren't supported.

| You also need | Details |
|---------------|---------|
| A computer that stays on | It needs to be on whenever you watch or record. |
| Hardware acceleration (recommended) | A graphics chip Chrome can use to encode video...it keeps the load on your computer down. Macs have it built in, and the Docker image can use an Intel GPU. PrismCast works without it, it's just harder on your CPU. |
| Memory | 2 GB or more is recommended. |
| A display | Chrome runs in a real window, so it needs a display to open on. A Mac works with no monitor attached, and the Docker image brings its own display. A Linux machine with no monitor needs a virtual display. A Windows machine with no monitor will likely need a stand-in too...a virtual display driver (software that acts as a monitor) or an HDMI dummy plug (a small plug that acts as one). The size of that display doesn't matter. |
| A player | Channels DVR, Plex, or anything else that plays HLS or MPEG-TS streams (the two video formats PrismCast serves). |
| A browser for the webUI | Safari 27.2 or later, or Chrome 157 or later, on whatever you open PrismCast's pages with...a computer, a tablet or a phone. Older browsers aren't supported. |
| Your TV services | Most channels only play once you've logged in to a service you subscribe to. |

Each channel playing at once uses more of everything...memory, CPU and GPU.

**Good to know.** The size of your display doesn't limit picture quality...a capture matches what the channel delivers, up to your **Quality Preset**.

## Installation

PrismCast can be installed via Homebrew on macOS, as a Node.js package on any platform, or deployed as a Docker container. For Docker, see [Docker / Container Deployment](#docker--container-deployment) below.

### Homebrew (macOS)

The recommended way to install PrismCast on macOS:

```sh
brew install hjdhjd/prismcast/prismcast
```

### npm (All Platforms)

PrismCast can also be installed globally as a Node.js package:

```sh
npm install -g prismcast
```

Once installed, you can start PrismCast with:

```sh
prismcast
```

To update PrismCast later, see [Help](#help)'s **Update PrismCast**.

### CLI Options

```
prismcast [options]

Options:
  -c, --console                   Log to console instead of file (for Docker or debugging)
  -h, --help                      Show this help message
  -p, --port <port>               Set server port (default: 5589)
  -v, --version                   Show version number
  --chrome-data-dir <path>        Set Chrome profile data directory (default: <data-dir>/chromedata)
  --data-dir <path>               Set data directory (default: ~/.prismcast)
  --list-env                      List all environment variables
  --log-file <path>               Set log file path (default: <data-dir>/prismcast.log)

Subcommands:
  prismcast service <action>      Manage the PrismCast service (install, uninstall, start, stop, restart, status)
  prismcast upgrade [options]     Upgrade PrismCast to the latest version (--check, --force)
```

### Running as a Service

For the best experience, install PrismCast as a service that starts automatically at login:

```sh
prismcast service install
```

This configures your system's service manager (launchd on macOS, systemd on Linux, Task Scheduler on Windows) to run PrismCast in the background.

The service runs with the PrismCast environment variables, such as `PORT`, that your terminal had set when you installed it. A restart keeps those settings,
even when it updates the service after an upgrade. To install with the settings in your current terminal instead, run `prismcast service install --force`.

Other service commands:

```sh
prismcast service status    # Check if the service is running
prismcast service stop      # Stop the service
prismcast service start     # Start the service
prismcast service restart   # Restart the service
prismcast service uninstall # Remove the service
```

## Choose Your Services and Log In

**Start PrismCast** and open `http://localhost:5589` in your browser. Tell PrismCast which TV services you have, then log in to each one.

1. Open the **Channels** tab. On a new install, **Service Setup** opens on its own...any time after that, it's under **Manage Channels → Service Setup**.
2. Check the services you have, then drag them into the order you want PrismCast to try them in. Click **Next**...Service Setup shows the first service on
   your list.
3. Click **Log in**. PrismCast opens that service in its Chrome window, on the machine PrismCast runs on, and gives you 15 minutes to log in.
4. Log in there, then come back and click **Done**. Service Setup moves on to your next service while PrismCast checks the login in the background...the
   result pops up on the page. Not ready to log in to one? Click **Skip** and come back to it later. (**Skip Setup** is a different button - it ends Service
   Setup altogether.)
5. After your last service, click **Finish**.

PrismCast tunes each channel from the first service on your list that carries it, and works its way down the list if that one fails. A channel that's only on
services you left unchecked stays out of your playlist and your Plex lineup (the channel lists Channels DVR and Plex read).

Chrome remembers your logins across restarts. Services do log you out from time to time...[Help](#help)'s **A service keeps asking me to log in** covers
that. If PrismCast runs on another machine or in Docker, you'll need screen sharing to reach its Chrome window...Help's **Displays, headless servers and
remote access** shows how, and [TV Provider Login](#tv-provider-login) covers Docker.

**Good to know.** While a login is open, PrismCast won't start any new streams - recordings included - until you click **Done** or **Skip**. Pick a moment
when nothing is about to record.

## Quick Start with Channels DVR

Channels DVR gets PrismCast's channels from a playlist address.

1. In Channels DVR, go to **Settings → Custom Channels**.
2. Click **Add Source** and select **M3U Playlist** (a playlist is the list of PrismCast's channels that Channels DVR reads).
3. Paste the playlist URL: `http://localhost:5589/playlist`
4. Set **Stream Format** to **HLS** (the format PrismCast streams in).

That's it...Channels DVR imports your channels on its own, and they show up in its guide. If a channel has a **Channel Number** and a **Station ID**, the
playlist carries them and Channels DVR uses them to match guide data.

If Channels DVR runs on a different machine, use the PrismCast machine's name or IP address in place of `localhost`. After you change your services or
channels, reload the playlist in Channels DVR to pick up the change.

**Good to know.** Choose your services first. Until you've saved your list of services, the playlist carries every channel that's turned on...including
channels on services you don't have. And until that list is saved, a channel that fails doesn't fall back to another service.

## Quick Start with Plex

Plex sees PrismCast as an HDHomeRun tuner on your network (an HDHomeRun is a network TV tuner that Plex already supports).

1. In Plex, go to **Settings → Live TV & DVR** and click **Set Up Plex DVR**.
2. Plex looks for tuners on your network and lists PrismCast. Select it.
3. If Plex doesn't list it, enter the address of the machine PrismCast runs on, followed by `:5004`, like this: `<your-prismcast-host>:5004`.
4. Let Plex finish its setup. It imports PrismCast's channels.

Plex shows each channel under its **Channel Number**. A channel without one gets a number from 1000 up. Running PrismCast in Docker? Expect to enter the
address yourself...Plex's search doesn't reach into the container.

The port, the name Plex shows, and the switch for being found on the network are all under **Settings → General**, in **Channels DVR and Plex**.

Plex lists your channels but can't play them? Plex plays each channel from PrismCast's web port, 5589...it needs to reach that port as well as 5004.

**Good to know.** The numbers PrismCast assigns can change when your lineup changes - including when a PrismCast update adds channels...if you want a channel to
keep its place in Plex's guide, give it a **Channel Number** of its own.

## Saved Logins and Automatic Login

Your saved logins live in PrismCast's Chrome profile folder - `chromedata`, inside PrismCast's data folder unless you moved it - under Chrome's basic
protection. Any backup or copy of that folder carries them...a Docker volume included.

PrismCast can log a service back in on its own when the service logs you out, with the password Chrome saved. It's off for every service until you turn it
on.

1. Log in to the service once in PrismCast's Chrome window, and save the password when Chrome offers.
2. Open **Channels → Services**.
3. Turn on the **Automatic login** switch on the service's row. **How it works**, at the end of the short line under the switch, says what PrismCast does for
   that service.

**Good to know.** For Disney+, Hulu, DirecTV Stream and Xfinity Stream, this switch lets any page of a site whose login Chrome saved ask Chrome for that login
without a prompt - third-party scripts included. Help's **What automatic login exposes** has the whole account. Read it before you turn the switch on.

A channel website - CNN.com or History.com, say - asks you to log in with your TV provider, and each site keeps its own link to it. Automatic TV Everywhere
login has PrismCast make that link for you, through a service you're logged in to. It's off until you turn it on...Help's **Automatic TV Everywhere login**
shows how. PrismCast sends no password to the site, but it does act for you there - it agrees to a terms prompt the way you would, and with YouTube TV it
continues past Google's request to share your account with the site.

## Help

Everything past the first run is in **Help**, on PrismCast's own page: its guides, troubleshooting, reference and the HTTP API. Open
`http://localhost:5589` and click **Help**.

## Platform Support

**macOS** is the primary development and testing platform. PrismCast is thoroughly tested on macOS and should work reliably there.

**Linux** is supported both natively and via Docker. The Docker image includes everything needed to run PrismCast (Chrome, virtual display, VNC access) and is the recommended approach for Linux server deployments. Native Linux installation works with Node.js and Google Chrome installed manually.

**Windows** is supported and users have reported success running PrismCast on Windows 11. Run PrismCast natively rather than under Docker Desktop, which has no access to GPU acceleration on Windows and delivers noticeably worse capture as a result. Hyper-V and WSL can also interfere with Chrome's capture pipeline, so if capture verification fails on a machine with Hyper-V enabled, disabling it is the known remedy. Windows is not the primary development platform, so bug reports and pull requests are always appreciated.

## Docker / Container Deployment

PrismCast provides a prebuilt Docker image with everything included: Google Chrome, a virtual display (Xvfb), VNC access, and a browser-based noVNC interface for logging in to your TV providers. The image is available on [GitHub Container Registry](https://github.com/hjdhjd/prismcast/pkgs/container/prismcast).

### Quick Start with Docker Compose

The repository includes a ready-to-use Docker Compose file. This is the recommended approach for Docker deployments.

1. Download the compose file and environment template:

```bash
curl -O https://raw.githubusercontent.com/hjdhjd/prismcast/main/prismcast.yaml
curl -O https://raw.githubusercontent.com/hjdhjd/prismcast/main/prismcast.env.example
```

2. Copy the environment template to `.env` and customize it:

```bash
cp prismcast.env.example .env
```

Docker Compose reads `.env` from the folder that holds the compose file and fills in the `${...}` values in the compose file from it, such as the ports and
`NOVNC_PASSWORD`. A PrismCast variable reaches the container only when it is listed in the compose file's `environment:` section, so to set one the
template does not include, add it to `.env` and to that list.

If the folder holds other compose files that use their own `.env`, keep PrismCast's settings in a separate file such as `prismcast.env` and pass
`--env-file prismcast.env` on every `docker compose` command for PrismCast, as in `docker compose --env-file prismcast.env -f prismcast.yaml up -d`.

If you already created `prismcast.env` from an earlier version of these steps, rename it to `.env` (or keep it and pass `--env-file` as above). Its
settings take effect the next time you run `docker compose -f prismcast.yaml up -d`.

3. Start the container:

```bash
docker compose -f prismcast.yaml up -d
```

4. Open `http://localhost:5589` for the PrismCast web interface and `http://localhost:6080/vnc.html` for browser-based VNC access to Chrome.

### Quick Start with Docker Run

If you prefer not to use Docker Compose:

```bash
docker run -d \
  --name prismcast \
  --shm-size=2g \
  -p 5589:5589 \
  -p 5900:5900 \
  -p 6080:6080 \
  -p 5004:5004 \
  -e NOVNC_PASSWORD=choose-a-password \
  -v prismcast-data:/root/.prismcast \
  ghcr.io/hjdhjd/prismcast:latest
```

### Ports

| Port | Service | Description |
|------|---------|-------------|
| 5589 | PrismCast | Web interface and HLS/MPEG-TS streaming |
| 5900 | VNC | Direct VNC access to the Chrome browser |
| 6080 | noVNC | Browser-based VNC access (no VNC client needed) |
| 5004 | HDHomeRun | HDHomeRun emulation for Plex |

### TV Provider Login

Logging in to a TV provider requires interacting with the Chrome browser running inside the container. The container includes two builtin options:

1. **noVNC (recommended)** - Open `http://localhost:6080/vnc.html` in any browser for a web-based view of the Chrome instance. No VNC client needed. Use this to complete TV provider logins, then return to the PrismCast web interface and click "Done" in its login box.
2. **VNC** - Connect any VNC client to `localhost:5900` for direct access. To require a password for VNC and noVNC connections, set `NOVNC_PASSWORD` in your `.env` file (or pass it with `-e` to `docker run`). VNC uses only the first eight characters of the password, and a password containing a `$` must be wrapped in single quotes in `.env`, as in `NOVNC_PASSWORD='pa$word'`.

Your TV provider sessions are stored in the persistent volume and survive container restarts.

### Display Resolution

The image brings its own display. The size of your display doesn't limit picture quality...a capture matches what the channel delivers, up to your **Quality
Preset**.

### GPU Acceleration

The Docker image supports Intel GPU hardware acceleration for significantly lower CPU usage. If your host has an Intel GPU with Quick Sync Video support, pass the GPU device to the container:

```yaml
# In your Docker Compose file:
devices:
  - /dev/dri:/dev/dri
```

Or with `docker run`:

```bash
docker run -d \
  --name prismcast \
  --shm-size=2g \
  --device /dev/dri:/dev/dri \
  -p 5589:5589 -p 5900:5900 -p 6080:6080 -p 5004:5004 \
  -e NOVNC_PASSWORD=choose-a-password \
  -v prismcast-data:/root/.prismcast \
  ghcr.io/hjdhjd/prismcast:latest
```

The container auto-detects the GPU and configures VA-API acceleration. The default driver (`iHD`) supports Intel Gen 9 (Skylake) and newer. For older Intel hardware, set `LIBVA_DRIVER_NAME=i965`. When no GPU is present, the container falls back to software rendering automatically.

### Container Environment Variables

The container accepts environment variables for both the virtual display and PrismCast itself. Display variables are set in the compose file's `environment:` section or via `-e` flags with `docker run`. PrismCast variables can be set the same way.

**Display and VNC:**

| Variable | Default | Description |
|----------|---------|-------------|
| `DISPLAY_NUM` | 99 | X11 display number |
| `SCREEN_WIDTH` | 1920 | Virtual display width in pixels |
| `SCREEN_HEIGHT` | 1080 | Virtual display height in pixels |
| `SCREEN_DEPTH` | 24 | Virtual display color depth |
| `NOVNC_PASSWORD` | (none) | Password for VNC/noVNC access. With Docker Compose, set it in `.env`. VNC uses only its first eight characters, and a value containing a `$` must be wrapped in single quotes. If unset, VNC is open without authentication and the container logs a warning at startup. |
| `LIBVA_DRIVER_NAME` | iHD | Intel VA-API driver. Use `i965` for pre-Skylake hardware. Only relevant when GPU is passed through. |

**PrismCast:**

| Variable | Default | Description |
|----------|---------|-------------|
| `PORT` | 5589 | HTTP server port |
| `HOST` | 0.0.0.0 | HTTP server bind address |
| `CHROME_BIN` | (auto) | Path to Chrome executable |
| `QUALITY_PRESET` | 720p-high | Video quality: 480p, 720p, 720p-high, 1080p, 1080p-high, 4k |
| `CAPTURE_AT_PRESET` | false | Always capture at the quality preset's resolution instead of the resolution each channel delivers |
| `VIDEO_BITRATE` | 12000000 | Video bitrate in bps |
| `VIDEO_BITRATE_MODE` | variable | Video bitrate mode: variable or constant; constant holds only with a hardware encoder on Linux or Windows |
| `AUDIO_BITRATE` | 256000 | Audio bitrate in bps |
| `FRAME_RATE` | 60 | Target frame rate |
| `HDHR_ENABLED` | true | Enable HDHomeRun emulation for Plex |
| `HDHR_PORT` | 5004 | HDHomeRun emulation server port |
| `HDHR_FRIENDLY_NAME` | PrismCast | Device name shown in Plex |
| `HLS_SEGMENT_DURATION` | 2 | HLS segment duration in seconds |
| `HLS_MAX_SEGMENTS` | 10 | Maximum segments kept in memory per stream |
| `HLS_IDLE_TIMEOUT` | 30000 | Idle stream timeout in milliseconds |
| `MAX_CONCURRENT_STREAMS` | 10 | Maximum simultaneous streams |
| `PRISMCAST_DATA_DIR` | /root/.prismcast | Data directory for configuration, channels, and logs |
| `PRISMCAST_CHROME_DATA_DIR` | (data-dir)/chromedata | Chrome profile directory for TV provider sessions |
| `PRISMCAST_LOG_FILE` | (data-dir)/prismcast.log | Log file path |

Run `prismcast --list-env` inside the container for a complete listing of all available environment variables.

### Persistent Storage

The compose file mounts a Docker volume at `/root/.prismcast`, which stores:

- **Configuration** - `config.json` with all PrismCast settings
- **Custom channels** - `channels.json` with user-defined channel definitions
- **Chrome profile** - TV provider login sessions and cookies
- **Logs** - `prismcast.log` for troubleshooting

This volume persists across container restarts and image updates. Back up this volume to preserve your configuration and login sessions.

### Updating

[Help](#help)'s **Update PrismCast** has the commands for Docker Compose and for `docker run`.

### Building from Source

If you prefer to build the Docker image yourself:

```bash
git clone https://github.com/hjdhjd/prismcast.git
cd prismcast
docker buildx build --platform linux/amd64 -f Dockerfile -t prismcast:local .
```

Then use `prismcast:local` as the image name in your compose file or `docker run` command.

## Contributing

Contributions are welcome! Whether it's bug reports, feature requests, new channel definitions, or pull requests, I appreciate your interest in improving PrismCast. If you've got a streaming site that works well with PrismCast, consider submitting a pull request to add it to the preconfigured channels.

## License

[ISC License](LICENSE.md)

Copyright (c) 2024-2026 HJD

## Acknowledgments

Special thanks to the [Channels DVR](https://getchannels.com/) team for creating such a wonderful DVR platform and for their work on [Chrome Capture for Channels](https://github.com/fancybits/chrome-capture-for-channels), which inspired this project.

## Development Dashboard

This is mostly of interest to the true developer nerds amongst us.

[![License](https://img.shields.io/npm/l/prismcast?color=636382&label=PrismCast&logo=data:image/svg+xml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHdpZHRoPSIxMDAwIiBoZWlnaHQ9IjEwMDAiIHZpZXdCb3g9IjAgMCAxMDAwIDEwMDAiPjxnIGZpbGw9IiNmZmYiPjxwYXRoIGQ9Ik0zODYgMjIwYy0xOCA2LTIyIDExLTQ2IDU1bC0xMSAxOS01NSA5OS00NCA4MS0xNSAyNi05IDE3LTUgOC0zMyA2MS02NCAxMTdjLTQgOS00IDI5IDAgMzdsNCA3YzYgMTQgMjQgMjggNDEgMzEgMTAgMiA1MzIgMiA1NDAgMCAzOS0xMCA1My00NyAzMi04NmExNTE0IDE1MTQgMCAwIDAtNjgtMTEzIDU1NyA1NTcgMCAwIDAtNzMtMTRsLTM2LTYtMTctMi0xNC0yLTE0LTItMTQtMi0yMS0zYy0zNy01LTQ4IDExLTE1IDIxbDI0IDcgMzIgOSA0MSA5IDEzIDMgMTIgMiA1NiAxNGMzIDEgNCAzIDExIDE1bDMzIDU3cTI2IDM5IDEwIDUwYy02IDItMjc5IDQtMjgyIDItMy0zLTEtNDc1IDItNDc4cTQtMyA3IDJsMyA2YTU3NiA1NzYgMCAwIDEgMzkgNjNsMjkgNTBjMTYgMjggMjIgMzIgMzkgMjRxMTgtNyAxMS0yMWwtNTMtOTAtNS03LTUtOS03LTEyYy0yMC0zNi00Ny01Mi03My00NW0tMjYgMjYyYy0xIDEzOS0xIDE0MC00IDE0MGwtNCAxLTc4IDM2LTIxIDEwLTI0IDExLTc3IDM0Yy00IDAgMi0xMiAyMS00N2wxMy0yMyAxMC0xOCA0MS03OCAzOS03MSA2LTEwIDYtMTEgNy0xMyA3LTEyIDYtMTIgMTItMjEgMzAtNTZjOS0xNiA4LTE2IDktNXptMCAyMTRjMCA0NSAyIDQxLTE2IDQxLTMzIDItMTUzIDItMTUzIDBsNS0zIDE0LTYgMTYtNyA1OS0yNiAyMS05IDQwLTE4YzE0LTcgMTMtOSAxNCAyOG00MzctNDM0cS0yMyAxMC04IDMzYTM0NyAzNDcgMCAwIDEgNTYgMTE3bDMgMTAgNCAyNGMxMSA1MyA1IDExOC0xNCAxNjZxLTExIDI0IDYgMzFjMjQgMTIgNDAtMTMgNTItODZhMzgxIDM4MSAwIDAgMC0xMC0xNTRjLTEyLTQ3LTM0LTk3LTU3LTEyOHEtMTYtMTktMzItMTNtLTc4IDYzcS0yMCA3IDMgNDJhMjUwIDI1MCAwIDAgMSAzMSAyMTJjLTQgMTIgNiAyNSAyMSAyNyAxNyAxIDI3LTIwIDMyLTcyYTMyMSAzMjEgMCAwIDAtNDMtMTg2cS0yMS0zNS00NC0yMyIvPjxwYXRoIGQ9Ik02NTQgMzY3YTMzOSAzMzkgMCAwIDAtNDkgMjNsLTc5IDM3LTQyIDIwLTEzIDYtMzEgMTZjLTE2IDEwLTIgMzEgMTYgMjNsNTctMjIgMjItOCAxOC03IDgtMyAyMS05IDIwLTcgNi0zIDIyLTkgMTItNSAxOS03YzIxLTkgMjYtMTYgMTktMzJxLTctMTktMjYtMTNtMzYgMTA3LTQwIDctMTQgMi0xMyAzLTE5IDMtMzIgNi0xNSAyLTE1IDMtNTEgMTAtMTIgMmMtMTMgMi0xOCAxMC0xMSAxNSA0IDIgMjUgMyAzOSAybDMyLTJjNzctNCAxMzktNyAxNTAtOWw5LTJjMjEtMyAxOS00NC0yLTQzeiIvPjwvZz48L3N2Zz4=&logoColor=%23FFFFFF&style=for-the-badge)](https://github.com/hjdhjd/prismcast/blob/main/LICENSE.md)
[![Build Status](https://img.shields.io/github/actions/workflow/status/hjdhjd/prismcast/ci.yml?color=636382&logo=github&logoColor=%23FFFFFF&style=for-the-badge)](https://github.com/hjdhjd/prismcast/actions?query=workflow%3A%22Continuous+Integration%22)
[![Dependencies](https://img.shields.io/librariesio/release/npm/prismcast?color=636382&logo=nodedotjs&logoColor=%23FFFFFF&style=for-the-badge)](https://libraries.io/npm/prismcast)
[![GitHub commits since latest release](https://img.shields.io/github/commits-since/hjdhjd/prismcast/latest?color=636382&logo=github&logoColor=%23FFFFFF&style=for-the-badge)](https://github.com/hjdhjd/prismcast/commits/main)
