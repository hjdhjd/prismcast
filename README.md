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
- **10 builtin services** - Hulu, YouTube TV, Sling TV, Fox One, HBO Max, DirecTV Stream, Spectrum TV, Xfinity Stream, Cox Contour TV, and Fios TV with hundreds of preconfigured channels ready to stream. Just log in to your TV provider and you're ready to go.
- **Fios TV channels you can play** - Fios TV lists the channels you can play. Some channels carry restrictions, such as ones your subscription doesn't include or ones Verizon makes unavailable to you, and those stay out of the list.
- **Native HLS streaming** - For TV Everywhere sites that deliver non-DRMed streams, PrismCast automatically bypasses screen capture and consumes the stream directly — delivering full service quality with significantly lower CPU usage. This is especially valuable for Hulu + Live TV subscribers who can use their TVE credentials to stream channels like A&E, Food Network, HGTV, History, Discovery, and many more at native quality through those networks' own sites. Also works with Fox One, Fox Sports, BET, C-SPAN, VH1, and others. DRM-protected services automatically fall back to screen capture.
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

### Reliability
- **Intelligent playback recovery** - Issue-aware recovery system that chooses the right fix for different problems. Buffering issues get different treatment than paused playback.
- **Resolution degradation detection** - Monitors video quality and recovers automatically when a stream has dropped below the best resolution it has delivered and has gone five minutes without climbing back.
- **Predictive pretuning** - Reads the Channels DVR programming schedule and pre-tunes upcoming channels before recordings start, reducing tune latency to near zero.
- **Circuit breaker protection** - Streams that fail repeatedly are automatically terminated, preventing resource exhaustion.
- **Health monitoring** - Builtin `/health` endpoint for integration with monitoring systems.
- **Graceful degradation** - If your display can't support your chosen quality preset, PrismCast automatically uses the best available resolution.
- **Channel guide precaching** - PrismCast reads the channel guides of the services you use after Chrome starts and about every six hours while nothing is streaming, and at once when you pick a service, so even a first tune can skip the guide search.
- **Who's watching screens** - When a site asks who's watching, PrismCast picks the account's first profile and carries on. Make the profile you want PrismCast to use the first unlocked one in your account.

### Technical
- **Native HLS segmentation** - Builtin fMP4 segmenter with no external dependencies for segment generation.
- **In-browser encoding** - The capture extension encodes each tab inside Chrome through WebCodecs, H.264 or HEVC with AAC audio, using hardware encoding where Chrome offers it, and PrismCast muxes the encoded samples into fragmented MP4 itself, so no FFmpeg process sits on the capture path.
- **Site profile system** - Data-driven configuration for handling different streaming sites. Profiles define how to find the video, handle iframes, manage multi-channel players, and more. Adding support for a new site often requires just a few lines of configuration.
- **Gracenote integration** - Channels can include station IDs for automatic guide data matching in Channels DVR.
- **MPEG-TS output** - In addition to HLS, PrismCast serves MPEG-TS streams for HDHomeRun-compatible clients. FFmpeg remuxes fMP4 to MPEG-TS with codec copy (no transcoding).
- **Modern codebase** - Clean TypeScript with ESM modules, full type safety, and comprehensive documentation.

## Requirements

- **macOS, Linux, or Windows** - PrismCast is developed on macOS and also runs on Linux (natively or via Docker) and Windows.
- **Node.js 22** or later (not required for Docker deployment)
- **Google Chrome** (PrismCast will try to find it automatically, or you can specify the path; included in the Docker image)
- **Channels DVR**, **Plex**, or any client that can consume HLS or MPEG-TS streams

## Installation

PrismCast can be installed via Homebrew on macOS, as a Node.js package on any platform, or deployed as a Docker container. For Docker, see [Docker / Container Deployment](#docker--container-deployment) below.

### Homebrew (macOS)

The recommended way to install PrismCast on macOS:

```sh
brew install hjdhjd/prismcast/prismcast
```

To update to the latest version, use the builtin upgrade command or Homebrew directly:

```sh
prismcast upgrade
# or: brew upgrade prismcast
```

### npm (All Platforms)

PrismCast can also be installed globally as a Node.js package:

```sh
npm install -g prismcast
```

To upgrade to the latest version, use the builtin upgrade command or npm directly:

```sh
prismcast upgrade
# or: npm install -g prismcast
```

Once installed, you can start PrismCast with:

```sh
prismcast
```

### CLI Options

```
prismcast [options]

Options:
  -c, --console                   Log to console instead of file (for Docker or debugging)
  -d, --debug                     Enable debug logging (verbose output for troubleshooting)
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

After upgrading PrismCast, restart the service to pick up the new version. If PrismCast is running as a service, `prismcast upgrade` will restart it automatically.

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

## Quick Start with Channels DVR

1. **Start PrismCast** and open `http://localhost:5589` in your browser
2. **Log in to your TV provider** - In Service Setup, which opens on your first visit and later from **Manage Channels → Service Setup** on the Channels tab, pick your services and click "Log in" for each. You can also click the login icon on any channel that needs a TV provider login. Finish logging in in the Chrome window that opens, then click "Done". PrismCast starts no new streams, recordings included, until you do.
3. **Add to Channels DVR**:
   - Go to Settings → Custom Channels → Add Source
   - Select **M3U Playlist**
   - Enter: `http://<your-prismcast-host>:5589/playlist`
   - Set Stream Format to **HLS**

That's it! Your channels will appear in the Channels DVR guide. Channels with a channel number configured in PrismCast will include it in the playlist for guide mapping.

To tune each channel only from the first source in your order, with no fallback to another source, add `?fallback=off` to the playlist URL: `http://<your-prismcast-host>:5589/playlist?fallback=off`. A channel whose first source cannot play then fails at once with the reason.

If you split your playlists by service with `?service=`, add `fallback=off` to each URL, as in `playlist?service=yttv&fallback=off`.
Each channel then tunes only on that playlist's service.

## Quick Start with Plex

PrismCast includes builtin HDHomeRun emulation, allowing Plex to discover it as a network tuner.

1. **Start PrismCast** — HDHomeRun emulation starts automatically on port 5004
2. **Add to Plex**:
   - Go to Settings → Live TV & DVR → Set Up Plex DVR
   - Enter your PrismCast server address with the HDHR port: `<your-prismcast-host>:5004`
   - Plex will detect PrismCast as an HDHomeRun tuner and import available channels
3. **Log in to your TV provider** - If channels require TV provider login, go to the PrismCast web interface at `http://localhost:5589` and log in from the alert at the top of the page or from the Channels tab

## Configuration

PrismCast includes a web-based configuration interface at `http://localhost:5589`. From there you can:

- **Manage channels** - View all available channels, add your own custom channels, or override the defaults
- **Filter services** - Choose which streaming services are active in your environment and filter channels accordingly
- **Turn on automatic login** - Choose on the Services tab which services PrismCast logs back in on its own, and whether it signs you in to channel websites
  through your TV provider
- **Adjust quality settings** - Choose from presets like 720p, 1080p, or 4K
- **Configure HLS parameters** - Segment duration, buffer size, idle timeout
- **Configure HDHomeRun** - Enable or disable Plex integration, set the HDHR port and device name
- **Tune recovery behavior** - Adjust how aggressively PrismCast recovers from playback issues
- **Backup and restore** - Download your configuration for safekeeping

The video bitrate setting caps what the encoder may spend. In variable mode, which is the default and the only mode Chrome offers on macOS, the encoder uses as much of that budget as the picture needs. A calm news studio encodes at a few megabits a second and a busy sports picture fills the budget. With the bitrate set to 15 Mbps, news channels averaged around 4 Mbps with peaks above 11 Mbps during fast motion, and a 60 fps sports channel ran at 12 to 15 Mbps. A stream running well under your setting is expected. Constant mode holds the encoder at the configured rate throughout and is available only with a hardware encoder on Linux or Windows.

Configuration is stored in `~/.prismcast/config.json` and your TV provider sessions are preserved in `~/.prismcast/chromedata/`. These paths can be customized via CLI flags (`--data-dir`, `--chrome-data-dir`, `--log-file`) or environment variables — run `prismcast --list-env` to see all available options.

### Saved Logins and Automatic Login

The logins Chrome saves for your TV providers live in PrismCast's Chrome profile folder (`~/.prismcast/chromedata/` by default), under
Chrome's basic protection. A backup or copy of that folder, a Docker volume included, carries them.

PrismCast can log a service back in on its own, with the password Chrome saved for it. Automatic login is off for every service until you turn on the service's
Automatic login switch on the Services tab of the Channels tab, and it is offered for HBO Max, Cox, DirecTV, Disney+, Hulu, Paramount+, Sling TV and Xfinity. The
note beside each switch sums up what PrismCast does for that service. When the login of a service whose automatic login is on lapses, PrismCast makes one attempt in
the background, tries again later when the service's login page was too slow to load, and otherwise makes no other until a login is confirmed. An attempt it cannot
finish leaves the login alert asking you to log in. When a service's login form has a box for agreeing to its terms, automatic login ticks that box the way you do
when you sign in, and leaves every other box on the form alone. When HBO Max asks you to agree to its terms before you sign in, automatic login agrees the way you
do. On Xfinity, automatic login also ticks Keep me signed in.

While automatic login is on for Disney+, Hulu, DirecTV or Xfinity, any script on a page of a site whose login Chrome saved, third-party scripts included, can
ask Chrome for that login without a prompt. That exposure comes with their automatic login, because Chrome does not fill their login pages on its own. Turning
automatic login on for one of them takes effect at once when the running Chrome started with any of them on, and otherwise at Chrome's next quiet restart,
which PrismCast runs once nothing has streamed for five minutes. Turning it off stops its attempts at once, while scripts keep their prompt-free answers until
the quiet restart after it is off for all of them.

Automatic login needs Google Chrome 126 or later. It uses a login Chrome saved in PrismCast's own window, so log in there once and accept Chrome's offer to
save the password. An attempt starts after PrismCast finds a service logged out, so the tune on that service that found it logged out still fails, and
turning automatic login on for a service the login alert already names takes effect the next time PrismCast finds that service logged out.

Automatic login never answers a step only a person can: it stops, and the login alert asks you to log in, when the login page asks for an emailed code,
shows a human check or asks for anything else a saved login cannot fill, or when Chrome has no saved login to fill its login fields or the page still asks
for the password after the saved one goes in. Sling TV's login page may show a human check, which stops automatic login. To clear a stop, click the login
alert's Log in button, finish logging in, accepting Chrome's offer to save or update the password, and click Done. Once PrismCast's check confirms the
login, automatic login runs again the next time the login lapses.

PrismCast can also sign you in to a channel website you watch through your TV provider, such as CNN.com or Food Network, whenever the site asks you to sign in with
your TV provider, whether for the first time or after its link lapses. This is off until you turn on the Automatic TV Everywhere login switch on Channel Website's
row of the Services tab, and one switch covers every channel website. About once a day, while nothing is playing, PrismCast checks the channel websites it has signed
you in to and signs you in again where a site has dropped its link. Some sites cannot be checked this way, and on those PrismCast notices only when a tune finds the
site asking, so that tune falls back to another of the channel's sources, or fails when it has none to try, and PrismCast then tries to sign you in for the next tune.
To sign you in, PrismCast works in the background: it clicks the site's TV provider button and chooses one of your services from the site's list, trying the services
you are logged in to in the order of Your Services. It sends no password, and the only thing it ever types is your TV provider's name into a site's provider search
box. When a site shows a terms prompt over its TV provider button or over your service in its list, PrismCast agrees to it the way you do when you link the site
yourself. When a site asks whether one of your services is your TV provider, PrismCast answers yes for the service it is trying and no for any other. PrismCast
declines a cookie banner it recognizes, as it does when it tunes, waits briefly for anything else in the way to clear, and stops if it does not. If the site sends
PrismCast to a service's own login page, PrismCast checks that service's login and tries your next service, and it stops wherever the site's own page asks for a
password or email. On Google's pages, when you link through YouTube TV, PrismCast chooses your Google account when Google shows only one, and continues past Google's
request to share it with the site, the way you do when you link the site yourself. PrismCast remembers which service linked each site whose link it can confirm, and
tries it first the next time. An attempt it cannot finish leaves the login alert asking you to log in, where the site's row keeps its Dismiss button, and PrismCast
tries that site again on its own while nothing is playing: an hour later, then six hours later, then once a day, and right away after you update PrismCast, until the
site is linked or you log in to it yourself. PrismCast signs you in to Fox One the same way once its own Automatic TV Everywhere login switch is on.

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

The virtual display resolution must match or exceed your configured quality preset. The default is 1920x1080, which supports all presets up to 1080p High; the 4K preset needs 3840x2160. Adjust `SCREEN_WIDTH` and `SCREEN_HEIGHT` if you need a different resolution.

| Preset | Minimum Resolution |
|--------|-------------------|
| 480p | 854x480 |
| 720p / 720p High | 1280x720 |
| 1080p / 1080p High | 1920x1080 |
| 4K | 3840x2160 |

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

To update to the latest PrismCast image using Docker Compose:

```bash
docker compose -f prismcast.yaml pull
docker compose -f prismcast.yaml up -d
```

If you use `docker run`, pull the latest image and recreate the container:

```bash
docker pull ghcr.io/hjdhjd/prismcast:latest
```

Then re-run your original `docker run` command. The persistent volume preserves your configuration, channels, and login sessions across updates.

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
