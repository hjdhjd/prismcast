# Changelog

All notable changes to this project will be documented in this file.

## 2.0.1 (2026-12-08)
  * Fix: Food Network, HGTV, TLC and the rest of that family of channels tune again from their own site. The family's site moved, and PrismCast now follows it to its new address, Discovery Networks...log in there once more with your TV provider, or turn on its Automatic TV Everywhere login switch on the Services tab and PrismCast links it through a service you're already logged in to.
  * Fix: screen capture works again on Linux, in Docker and on Windows, where 2.0.0 could fail to start any capture. On Linux, in Docker and on Windows N editions, Chrome can't encode the audio itself, so PrismCast now has FFmpeg encode it...the video is still encoded by Chrome. On other Windows editions, Chrome encodes audio at up to 192kbps, so PrismCast uses the closest rate Chrome accepts when Audio Bitrate is set higher. Nothing changes on macOS.
  * Housekeeping.

## 2.0.0 (2026-12-07)
  * **Behavior change: if you run PrismCast as a service on macOS or Windows, run `prismcast service install --force` once after upgrading. Your service then runs at normal priority, so captures stay smooth even while your computer is busy with other work. On macOS, reinstalling also restarts the running service, so its new settings take effect right away.**
  * **Behavior change: if you installed PrismCast with Homebrew and run it as a service, run `prismcast service restart` once after upgrading to this release. Later upgrades come back up on their own and keep your service settings.**
  * Behavior change: each channel's own service choice resets at this upgrade. This is by design: a channel can now have several sources (see channel sources below), so you set your order once with all of them in view. Your user channels, custom URLs and channel edits carry over unchanged. The services you had selected become Your Services, and the first time you open the web interface after upgrading, a one-time prompt offers Save My Order and Keep Current Setup. If you never chose a service list, every channel stays and tunes as before, without fallback, until you save one. Downgrading to an earlier PrismCast is not supported. To go back, restore the copies of your files PrismCast saves before upgrading, in its `snapshots` folder with names ending in `.pre-v2.0.0`.
  * Behavior change: HDHomeRun channel numbers can shift once at this upgrade - channels with no channel number of your own are numbered alphabetically from 1000, and a channel can now return to the lineup through any of its sources, which moves the numbers after it. A channel number you set yourself keeps its place, so set one for each channel your guide matching relies on.
  * Behavior change: settings that changed - the Capture Mode setting is gone, since there is one way to capture now. PrismCast now gives up on a source still failing at the end of its Circuit Breaker Window, so if you raised Circuit Breaker Threshold to keep a struggling stream going longer, raise Circuit Breaker Window instead.
  * Behavior change: site profiles are named for what they do - the builtin profiles are now standard, clickToPlay, embeddedPlayer, dynamic, multiVideo, multiChannelTiles and multiChannelThumbnails. Your channels, custom profiles, domain mappings and channel health carry over at the upgrade, and service packs and channel exports that use the old names still import. A stream URL naming an old profile still tunes it and logs a warning to update the URL, since the old names stop working in a future release. A custom profile of yours that shares a new builtin name is renamed with -custom added. The custom profile options to request fullscreen and press the f key are gone.
  * Behavior change: the playlist's `?service=` filter matches the source you ranked first for each channel, so a filtered playlist changes only when you change an order, and `?service=direct` also finds a channel's own website. A saved `?service=-direct` playlist link now also leaves out E!, Oxygen, Syfy and USA when they tune from their own websites. To keep them, list the services you want instead, such as `?service=usa,hulu`.
  * Behavior change: the web API follows channel sources, with changes that break existing scripts - `POST /config/service-filter` is now `POST /config/service-order`, whose body names the ranked list as `services` in place of `enabledServices`. `PUT /config/channels/:key/service`, `POST /config/service-bulk-assign` and `POST /config/service-bulk-restore` are gone, and `PUT /config/channels/:key/sources` saves a channel's source order and switches. `PUT /config/channels/:key` no longer takes the full channel object, and a top-level `url`, `profile` or `channelSelector` is refused. The API reference in Help describes every route.
  * Behavior change: the web interface now needs Safari 27.2 or later, or Chrome 157 or later. A page that can't load says so.
  * Behavior change: Docker Compose reads your settings from `.env`. If you created `prismcast.env` from the earlier instructions, rename it to `.env`. You can now set `NOVNC_PASSWORD` there to require a password for screen sharing, and the container logs a warning when none is set.
  * New feature: a redesigned capture engine - PrismCast now captures through its own Chrome extension, built for exactly what PrismCast does. Less CPU and memory per capture, no FFmpeg process per stream, and HLS segments that hold to your configured duration. Encoding still happens inside Chrome, with hardware encoding wherever your GPU offers it. The Chrome window stays minimized, guide reads included, and comes forward only while you log in to a service. Embedded players now fill the whole capture, and the fullscreen warnings are gone.
  * New feature: captures sized to each channel's picture - PrismCast learns the resolution each of a channel's sources actually delivers and captures at that size, up to your quality preset, so a channel that tops out at 720p is captured at 720p instead of being upscaled to fill a 1080p or 4K preset. It remembers what it has learned across restarts. The stream detail says why a capture has its size, and the HDHomeRun status.json reports each active capture's size. A new Always Capture at Preset setting in the Capture section, off by default and also set with the `CAPTURE_AT_PRESET` environment variable, keeps every capture at the preset's resolution.
  * New feature: Video Bitrate Mode - a new setting in the Capture section chooses between a variable bitrate, the default, and a constant one. It can also be set with the `VIDEO_BITRATE_MODE` environment variable, and it is disabled, with the reason shown, on a machine whose Chrome encoder cannot hold a constant rate. Under variable mode the Video Bitrate setting is a ceiling. The mode, the quality preset and the capture codecs all apply to the next stream you start, with no restart.
  * New feature: Fios TV provider - log in, browse the lineup, and tune its channels through the live guide, local affiliates included. It lists the channels you can play, leaving out ones your subscription doesn't include or ones Verizon makes unavailable to you. A Fios TV login lasts at most 30 minutes without one of its pages open, so after PrismCast has been off longer than that you log in again with your password. Thanks to @hofs1 for the collaboration.
  * New feature: channel sources - a channel can now be reached through every service that carries it, its own website among them, and PrismCast tunes it from the first source that works. You rank the services you have once, in Your Services on a new Services tab beside Channels, with Channel Website always on the list and first by default. Each channel can keep its own order and switch any of its sources off. A channel is in your playlist and HDHomeRun lineup when any of its sources is on your list and switched on. Your Services replaces the service filter and the Set all channels to menu.
  * New feature: tunes fall back to a channel's next source - when a tune fails before its first video, PrismCast tries the channel's next source on the same stream, so Channels DVR keeps receiving the startup picture and a Plex client that reconnects joins the tune in progress. A tune moves on whatever stopped it: a channel that isn't found, a login screen, a page error, a player that never starts or a service at its stream limit. Sources that probably cannot play right now are tried last: one that needs you to log in, one that failed recently, and one on a service at its stream limit. When a source has shown no video after 17 seconds, PrismCast tunes the next one beside it and keeps whichever plays first. Fallback starts once you save Your Services. To turn it off for a playlist, add `fallback=off` to its M3U URL, and each channel tunes from its first source alone and never moves to another source mid-stream.
  * New feature: mid-stream failover - a stream whose source stops playing moves to the channel's next source once that source's own recovery has run out, and it does not end. One playlist continues, so Channels DVR records straight through and Plex stays connected. A source that fails mid-stream goes last on the channel's next tunes for 15 minutes.
  * New feature: stream limits - a tune that runs into DirecTV Stream's one-tab screen stops within a second and moves to the next source. When the stream holding that slot is PrismCast's own, one a viewer left after changing channels, PrismCast ends it and tries the source once more. A running stream whose recovery hits its service's limit screen moves to another service instead of tuning the same one again.
  * New feature: automatic ranking - a switch on the Services tab, off by default, orders each channel's sources by how reliably they have played, then by picture quality, and uses your order where they tie. Failures that are no fault of a source never count against it. A channel can follow the Services tab or turn ranking on or off for itself, its editor says why each source moved, and a pushpin anchors a service, or a single source, at the place your order gives it while ranking sorts the rest.
  * New feature: a login alert - when a service needs you to log in, an alert at the top of every page names it with Log in and Dismiss buttons. Once you finish logging in, PrismCast checks the login and shows the result. Channel websites that need a login show in the alert like a service. While PrismCast is running, it also renews short-lived logins shortly before each expiry for the services you use.
  * New feature: automatic login - when a service's login lapses, PrismCast can log it back in on its own with the password Chrome saved for it. It's off by default and offered for HBO Max, Cox, DirecTV, Disney+, Hulu, Paramount+, Sling TV and Xfinity. To turn it on, use the Automatic login switch on the service's row of the Services tab. PrismCast makes one attempt in the background, and when a step needs a person, such as an emailed code or a human check, it stops and the login alert says why. It needs a login saved in PrismCast's own Chrome window. Read What automatic login exposes in Help before you turn it on.
  * New feature: automatic TV Everywhere login - when a channel website asks you to log in with your TV provider, PrismCast can make that link for you in the background, through a service you're logged in to. It is off until you turn on Automatic TV Everywhere login on the Channel Website row of the Services tab, and one switch covers every channel website. A tune that finds a site asking doesn't wait for the link: it plays from another of the channel's sources, and PrismCast links the site for the next tune. PrismCast sends no password to the site, but it does act for you there; see What automatic login exposes in Help.
  * New feature: a redesigned web interface - PrismCast now opens on an Overview of what's running, what needs your attention, and where to go next. Stop a stream right from its row, and a Restart needed marker tells you when a saved setting or an installed upgrade is waiting on one. A new color palette comes with Auto, Light, and Dark themes, and the layout works on a phone as well as a desktop. Add PrismCast to your Dock or Home Screen and it opens in a window of its own.
  * Improvement: one channel editor - a channel opens for editing in a dialog over the table, with Details and Sources tabs and one Save and Cancel for both. The Sources tab lists each source with its own URL, profile, channel selector, switch and status, and takes one custom source through Add Custom Source. In the table, the Sources cell names the source the next tune tries first. Browse Channels adds a service as a source, and unchecking it turns that source off for the channel, deleting nothing.
  * Improvement: Settings, Help and everyday use - the Configuration tab is now Settings, grouped by what each setting controls. It counts your unsaved changes, keeps them if the page reloads, and offers Discard Changes. PrismCast's documentation now lives in a Help tab you can search, with the API reference alongside. A delete or a change happens right away and offers an Undo in place of an "are you sure?", every tab bar works with the arrow keys, and a screen reader announces toasts, Chrome's health, a new login need and a field's error as they happen. A channel change saved in one browser window shows up in every other open one, and motion holds still if your system is set to reduce motion.
  * Improvement: channel guides stay current on their own - PrismCast reads the guides of the services you use after each Chrome launch and about every six hours while nothing is streaming, and at once when you pick a service in Service Setup. A service keeps its channel list until a new read succeeds.
  * Improvement: faster, steadier tunes - a guide tune plays as soon as the guide's data identifies the channel, Hulu channels tune about a second faster, and Xfinity and Cox guides load at full speed. Who's watching screens and consent prompts no longer stop a tune, and stopping a stream during its tune ends the tune at once. The startup picture a client plays while a channel tunes now matches the capture's own size and codec, so the switch to the live picture carries no change in size. A browser that could not start captures comes back on its own while its streams keep running.
  * Improvement: clearer messages and logs - a refused setting or request says in one sentence what was wrong, and a tune of a channel your provider plays only on its home network now says so. A stream that fails to start logs every cause behind the failure, a stream's end line names what ended it and counts its recovery attempts, and the log warns when a stream's sound and picture fall more than half a second out of step.
  * Improvement: backups, imports and service packs - the channels export carries each channel's source order and switches, and importing it restores them along with the channels you added through Browse. A long channel list now imports, up to 10 MB, and service packs include your own Autodetect channels.
  * Fix: tunes land on the right channel and stay on the right video - ESPN tunes ESPN rather than ESPN2, names match whether written with straight or curly apostrophes, the guide finishes loading before PrismCast picks a channel, YouTube TV finds channels with a recording in progress, and Hulu tunes land on the right channel more reliably. On a page of several videos, a stream keeps to the one it chose until that video ends or leaves the page.
  * Fix: recovery follows through, with fewer needless interruptions - a channel whose player fails its first load plays within seconds, a stream stuck on a frozen tab moves to another source or ends instead of recording a frozen picture, and a capture that loses its sound is replaced with a fresh one. A dark or still picture no longer looks like a stall, a brief dip in picture quality no longer interrupts a stream, and a stalled or crashed channel no longer takes down other channels from the same service. Sites that lock their player's volume now record with sound.
  * Fix: native HLS channels keep playing through their access refreshes - a channel no longer swaps feeds every 30 seconds after tuning or loses its picture when the service hands it a feed that restarts its numbering. PrismCast reads two more token formats, so more services get a scheduled refresh instead of a stall.
  * Fix: individual services - Hulu Live tunes and guide reads always enter through Hulu's Live TV page, since a direct request for the guide no longer works; Hulu no longer looks like it needs a login while its Who's Watching page shows after you log in; DirecTV Stream's guide fallback opens the guide before looking for the channel; the CBS channel's cbs.com source opens the TV provider live stream page; and a Fox guide that never renders reloads and retries like every other guide.
  * Fix: cleaner stops, restarts and upgrades - a restart or an upgrade shuts down as cleanly as a service stop, saving where each recording has reached so its timeline continues when PrismCast comes back. Chrome's session cookies are kept across restarts and reboots, and a restart on Windows after you save settings starts PrismCast again once it has exited. A service restart after an upgrade keeps the settings the service was installed with, such as a custom port or Chrome's location, and in a Docker container `prismcast upgrade` prints the README's Docker Compose commands.
  * Fix: pretunes and HDHomeRun clients - a client that joins a pretuned stream keeps it past the pretune's safety timeout, a pretune stops once another request starts a stream for its channel, and a tune that arrives while every tuner is busy gets an All Tuners In Use response instead of a stream that opens and closes with no picture.
  * Fix: PrismCast keeps time when the computer's clock changes - a time sync or a manual change to the clock no longer throws off running streams, tunes, or recovery.
  * Fix: the Docker image - Intel hardware video encoding (VA-API) stays on, where the options PrismCast starts Chrome with could switch it off, and Chrome's window fills the screen sharing display. Thanks to @rochdev and @bnhf for the contributions.
  * Fix: smaller fixes - channel health loads every entry it can read past a damaged one and never writes over a file it could not read, an M3U whose stream addresses are written in capitals now imports, an import file that can't be read says so, the channel table's tag filter holds through table updates, and tabs and links switch in place in Safari on iPad and iPhone, without reloading the page.
  * Housekeeping.

## 1.14.0 (2026-10-08)
  * New feature: settings apply without a restart wherever they can - every setting now says whether it takes effect immediately, at the next stream, or after a restart, and the settings page marks the ones the running server has not yet taken. Saving applies what it can on the spot: the service filter, the discovered Channels DVR host, the stream limit, the HTTP log level, the browser startup timeout, the log size limit, the stale-page cleanup interval, and the precache list all apply live, and a newly selected precache service is precached at once; the segment duration, monitor interval, bitrates, and frame rate apply to the next stream you start while running streams keep the values they started with; and the save confirmation tells you which settings applied, which wait for a restart, and which were refused. The backup import follows the same rules.
  * Fix: the captured picture stays full-frame on Chrome 154 - Chrome 154 could leave a letterboxed picture after a capture tab was brought forward, so PrismCast now re-affirms the capture surface through the page's own session, and a capture whose surface setup fails is retried once before the tune gives up.
  * Fix: stall detection and the frame rate follow your settings - tiny-segment stall detection derives its byte floor and evidence window from the configured segment duration and bitrates, so a low-bitrate preset no longer trips a false stall and a high-bitrate one is caught in time, and the configured frame rate holds the capture track to that rate on both bounds.
  * Fix: a recording keeps playing cleanly across a replaced tab or a PrismCast restart - the stream's timeline continues where it left off instead of restarting, and the startup resume line reports where the previous session's output actually reached.
  * Fix: a channel switched back to its original predefined service behaves as that service everywhere - browsing, tuning, sign-in, health, and the service playlists - and the browse modal keeps a channel's custom URL instead of adding a duplicate service.
  * Fix: startup, shutdown, and Chrome cleanup are sturdier - PrismCast claims its single-instance slot before anything writes to the data directory and recognizes a running instance whatever command launched it, a shutdown signal during startup and a hangup both shut down cleanly, the log trim measures in bytes and never runs while the logger is shutting down, and the Chrome profile cleanup leaves a profile alone while another Chrome outside PrismCast holds it.
  * Fix: a settings file PrismCast cannot read or parse is reported with its cause, a save against it is refused with one clear status, and a change that applied but could not be saved is reported to you in the web interface.
  * Fix: web interface and HDHomeRun details - every failed request in the web interface is logged, the bulk-assign select follows the service filter in Safari, a stream row updates its channel name as soon as the channel is identified, the HDHomeRun server logs its request errors and a refused discovery change names the port and the error, a new HDHomeRun port is bound before the old one is released, and the command-line help reads every default and port from the configuration.
  * Fix: HBO Max channels tune on a cold start - a freshly started PrismCast could not tune any HBO Max channel until it had already read the HBO Max lineup, so a tune now goes to HBO Max's live channel hub itself, finds the channel on the rail, and plays. A custom channel pointing at the HBO Max home page is taken to the hub the same way.
  * Housekeeping.

## 1.13.0 (2026-09-25)
  * New feature: a hide selector for site profiles - name a page element in a profile and PrismCast hides it before capture, so a banner or offer bar a site paints over its player stays out of your recording. The builtin CNN.com profile uses it to keep CNN's subscription offer bar out of the picture.
  * Fix: a tune that meets a Chrome that can no longer start captures now heals itself instead of failing - the tune waits for PrismCast's capture check to confirm the problem, Chrome is relaunched as soon as nothing else is recording, and the tune retries once on the fresh browser. The blind second attempt 1.12.1 made before giving up is gone, since it never rescued a tune.
  * Fix: when a tune fails during setup, Channels DVR now sees the real reason - a stream that could not be set up answers the player's request with its actual failure status instead of a generic not-found, and a tune refused for capacity tells the player when to try again, whichever way it connected.
  * Fix: Hulu channels discover and tune again when Hulu's live guide refuses to load directly - PrismCast now enters the guide through Hulu's home page when the direct route fails.
  * Housekeeping.

## 1.12.1 (2026-09-04)
  * Improvement: PrismCast stays out of your way while it captures - capture tabs open in the background of one shared Chrome window, your own tab stays selected and is handed back whenever a tune has to bring a capture tab forward for a moment, a capture tab you click on snaps back to its capture view within about a second, and channel discovery renders its guide in a window of its own so the shared window can stay minimized. The window also keeps whatever size and placement you last gave it.
  * Improvement: replacing a hung tab no longer puts the recording at risk - the replacement is built and tuned first while the old capture keeps running, so a replacement that fails leaves your recording exactly where it was.
  * Fix: screen-capture recordings on Retina and other high-density displays no longer show the intermittent corruption 1.12.0 could produce - the cut-off picture, frozen bands, and zoomed bumper frames. As part of this, the Chrome window now stays on screen while any screen-capture stream is running and minimizes again when the last one ends. That is expected, and the Help page explains it; native HLS channels never use the window, so it stays minimized for those.
  * Fix: the captured picture fills the frame more reliably - page elements can no longer sit on top of the video, a player's own sizing can no longer leave the picture shifted or letterboxed, and fullscreen is verified in both dimensions. Most builtin profiles no longer need the player's own fullscreen mode; Hulu Live and embedded-player sites still use it, and the Help page names the profiles that bring the Chrome window forward during a tune.
  * Fix: resolution recovery no longer misfires on an ordinary adaptive quality dip - it triggers only when the picture collapses below a third of the best resolution the stream has delivered. The stream detail now shows the source resolution beside the capture resolution, so you can see what the site is actually sending.
  * Fix: a Chrome that can no longer start new captures is handled gracefully - your running recordings keep going, new tunes are refused at once instead of failing slowly, a capture that fails to start is retried once before the tune gives up, and PrismCast relaunches Chrome on its own once the last stream ends. The web interface and the health endpoint show when a relaunch is pending.
  * Fix: stream recovery spends less time on lost causes - a native stream that stalls no longer drops to screen capture while its recovery is still settling, a failed tab replacement on a broken Chrome no longer delays the next attempt, and a stream that cannot be revived ends immediately instead of two minutes later.
  * Fix: Plex and other HDHomeRun clients no longer stall or show a broken picture when a stream changes underneath them - whether a replaced tab came back with different encoder settings, a native stream fell back to screen capture, or a native channel switched its stream parameters mid-stream, the client is disconnected so it reconnects cleanly into the new stream.
  * Fix: channel discovery is steadier - a scan that comes back with only a small fraction of the saved lineup leaves the saved lineup in place, and each scan runs under its own time limit.
  * Fix: BET.com no longer provides a live stream, so the builtin BET channel now tunes through your television provider only.
  * Fix: web interface details across the channel table and status views - the tag filter funnel, the playlist hint icon, and the tag filter's Show None toggle respond to clicks again; every stream row's tint follows its own health color in both themes; the predefined-channel hint, the playlist hint icon, and the restart dialog's buttons read correctly in dark mode; health updates reach every channel of a service, including ones the table's current filter hides; a native stream's issue label names the current cause of its trouble; a channel hosted at a bare IP address such as 10.0.1.50 is labeled by the whole address instead of "1.50"; and the log API reports an unrecognized level filter instead of silently ignoring it.
  * Fix: the log file is complete at both ends and survives a flaky disk - the earliest startup lines are written as soon as the log opens, the shutdown lines land in the file before the process exits, a crash before the log opens still leaves its last lines in the log file, a disk that briefly refuses writes no longer costs you the shutdown lines or the first minute of the next run's log, and anything logged after the logger has stopped goes straight to the file instead of being dropped. HTTP request lines report the full request time, slow requests are always logged, and console-mode request lines carry one timestamp instead of two.
  * Fix: Ctrl-C and a service stop shut PrismCast down cleanly, and Chrome closes through its own shutdown so its profile - your sign-ins included - is saved properly.
  * Fix: configuration edge cases - the settings page's environment-override badge shows the value actually in effect, an environment variable with an unusable value is warned about in the log every time settings load, startup enforces the same limits the settings form does (a log-size limit below 512 KB is now refused at startup as the form already refused it), a custom domain mapping for a subdomain of a builtin site is accepted, every text field of a custom profile is cleaned on save, and a startup that repairs a corrupt settings or health file reports it once instead of twice.
  * Fix: a cookie-consent banner that pops up after the video is already playing fullscreen is still dismissed, and overlay handling stays active for the whole of a tune rather than a fixed window.
  * Fix: a Chrome tab that opens after PrismCast has given up waiting for it is closed instead of lingering for the browser's lifetime.
  * Fix: a Pacific-feed channel keeps every provider it should - a provider whose channel name merely contains "East" or "West" (Starz Encore Westerns on Sling, for example) was being mistaken for a timezone feed and dropped from the Pacific channel.
  * Fix: PrismCast no longer answers HDHomeRun discovery requests meant for another tuner on your network.
  * Housekeeping.

## 1.12.0 (2026-08-24)
  * New feature: every quality preset on every display - each capture page now renders at the quality preset you've chosen, whatever the size of the display or browser window behind it. A headless Mac, a Docker container, or a machine with a modest monitor captures at full preset resolution, with no dummy plug, no screen-size environment variables, and no borrowing a 4K monitor to get things going. The 4K preset works on any hardware, streaming sites serve their best rendition because their players see a full-size viewport, and the settings dropdown lists every preset without caveats. Login mode keeps using the browser window's own size, so signing in to your TV provider looks and works exactly as before. If your display happens to be smaller than the preset, a one-line note at startup lets you know and confirms that capture is unaffected.
  * Fix: capture keeps working on Chrome 149 and later - Chrome has tightened how it loads unpacked extensions, so PrismCast now marks its own Chrome profile as trusted at every launch and the capture extension loads just as it always has. No Developer Mode toggle, patched files, or pinned Chrome version required.
  * Fix: in-app upgrades complete cleanly on Windows - the web interface now hands the install to the same detached helper the command-line upgrade uses, which waits for PrismCast to exit before installing so Windows file locks stay out of the way. The upgrade toast also tells you what actually happened, including where to find the helper's log.
  * Fix: instant stream startup works with a system FFmpeg - if the bundled FFmpeg download didn't complete during installation, preroll generation now uses the FFmpeg already on your PATH, so machines that bring their own FFmpeg keep instant startup.
  * Housekeeping.

## 1.11.1 (2026-08-23)
  * Fix: PrismCast starts on Node 22 again - v1.11.0 depended on a capability that only ships natively with Node 24, so Docker deployments and any Node 22 installation failed at startup with "AsyncDisposableStack is not defined". PrismCast now supplies that capability itself on older runtimes, and the `NODE_OPTIONS` workaround from the forum is no longer needed.
  * Housekeeping.

## 1.11.0 (2026-08-16)
  * New feature: HDHomeRun LAN discovery - PrismCast now responds to standard HDHomeRun discovery broadcasts on UDP port 65001, so Plex finds PrismCast on the local network automatically without entering an address by hand. The new "Enable LAN Discovery" setting under HDHomeRun / Plex is on by default; turn it off in multi-tenant environments or when another real HDHomeRun device is already on the network. Channels DVR users continue to add PrismCast manually as a Custom Channels source - Channels DVR's HDHR auto-discovery assumes the standard HDHomeRun port 80, which most installations cannot bind.
  * New feature: automatic consent-prompt handling - sites that gate their player behind a cookie-consent or "enable tracking" prompt now tune on their own, so channels like France 24 work on a fresh setup. Prompts that can't be handled automatically point you to dismiss them once in login mode.
  * New feature: a per-channel "always use screen capture" option - for sites whose native HLS stream misbehaves, you can now force a channel to skip native streaming from the channel editor.
  * New feature: channel lineups now persist across restarts - PrismCast remembers each service's discovered channels and their direct watch addresses, so after a restart you can tune immediately even if the startup channel scan failed or hasn't run yet. A remembered address is always verified on use: if it has gone stale, the tune falls back to the guide in the same attempt and the lineup refreshes itself on the next successful scan.
  * Improvement: HDHomeRun emulation settings now apply live - turning emulation on or off, or changing the port, friendly name, or device ID, takes effect immediately without restarting the server. Settings outside HDHomeRun still require a restart, and the save confirmation tells you which changes applied live and which need one.
  * Improvement: PrismCast now recovers automatically when Chrome is connected but can no longer actually capture video - a state that used to produce silently broken streams until you restarted the server. It checks real capture readiness at every browser launch and relaunches a browser that has gone bad, with a loop-safe governor that backs off instead of thrashing when a browser keeps failing.
  * Improvement: a provider's guide page failing to render is now retried instead of accepted - the startup channel scan reloads and re-reads a service that returned no channels (and takes one more pass a few minutes later if it's still empty), and a tune that finds no guide reloads the page and retries channel selection once. Together these address the "zero channels precached, tuning failed until a restart" failure some services could hit on a slow boot.
  * Improvement: native HLS streaming is more robust over long recordings - encrypted streams now tolerate brief network hiccups on the audio track as patiently as on video, malformed decryption data is dropped instead of garbling the picture, channels with short-lived access tokens (some sports feeds) refresh cleanly at the token boundary instead of repeatedly reloading the page, and memory stays flat across very long sessions.
  * Improvement: the web interface is hardened against malformed or malicious channel data - logos, service URLs, show names, and stream URLs are consistently escaped and link schemes vetted, so untrusted text from a provider or imported service pack can't break the page or inject markup.
  * Improvement: when a Sling TV channel isn't found, the suggested-channels list in the log now leaves out channels a builtin preset already covers, matching the other providers.
  * Improvement: robustness work across the debugging surface, login-tab handling, and ad-hoc streaming, with no change to normal operation.
  * Fix: high-bitrate native HLS channels no longer degrade and fail after roughly an hour - PrismCast downloads several segments in parallel while serving them strictly in broadcast order, so delivery keeps pace with channels like Marquee Sports, and stopping a stream cancels its in-flight downloads immediately. A corrupted or truncated video fragment can no longer freeze the server in an endless parsing loop, and a failed audio-mute step can no longer take down a native stream.
  * Fix: channels that deliver modern fMP4/CMAF video over HLS now stream natively end to end - initialization data is carried through, segments are served under their true container type, and HDHomeRun/MPEG-TS clients receive a proper remux - so channels like Marquee Sports play correctly. Quality selection is also smarter about imperfect providers: when the top variant is broken, tuning falls back to the next-best feed instead of abandoning native streaming, the audio track is paired to the video variant actually selected, recordings no longer drift out of sync when a stream brings up a second audio or video track partway through capture, and encrypted channels whose playlists write the decryption IV in uppercase hex decrypt correctly.
  * Fix: native HLS streams now stay locked to the channel you tuned - the manifest PrismCast adopts is tied to the channel actually selected rather than whichever happened to arrive last, a token refresh hours into a recording re-tunes and verifies that same channel instead of silently drifting to the provider's default, and a refresh that hits transient trouble retries with backoff while binding the best feed the running stream can actually use, so token-protected channels survive refresh trouble without timers piling up.
  * Fix: services that put a static "channel bumper" in front of their live player (PBS Kids, for example) no longer produce a frozen stream that repeats one slate image - PrismCast now recognizes the bumper at tune time and serves the channel through screen capture immediately.
  * Fix: channel recovery is more reliable across providers - a stream that has to re-tune itself on Xfinity, Cox, DirecTV, or Hulu no longer stalls or falls back to a slow full guide reload; empty-guide recovery on Spectrum and YouTube TV recovers the one stream alone instead of clearing site data out from under a second active stream on the same service, releasing the browser resources it borrowed; and a resolution-degraded stream no longer gets stuck in a recovery loop after the page reloads.
  * Fix: Hulu channels whose guide name differs from the name you tune - local affiliates showing call signs, and punctuation variants like C-SPAN3 - now reuse their remembered guide position on repeat tunes instead of re-running the full 10-15 second guide search every time.
  * Fix: a browser tab that freezes mid-stream can no longer snowball into a dead recording - health checks now run one at a time instead of piling up against the frozen tab, where the pile-up could burn the entire recovery budget in an instant and terminate the stream while the real fix (replacing the hung tab) was still in flight. Hung tabs are still detected and replaced in about twenty seconds, and each recovery gets its full grace period, measured from when the recovery finished rather than when the health check began.
  * Fix: a channel's remembered direct watch URL now survives a tune that fails because the page or tab died mid-tune - only failures that say something about the URL itself evict it, so one browser hiccup no longer forces every later tune through full guide navigation, the path most likely to also be struggling during a provider incident.
  * Fix: nothing left over from an old stream can disturb a newer one on the same channel - a stream that is re-tuning no longer interferes with its replacement, a circuit-breaker verdict arriving after the channel was re-tuned terminates only the stream whose monitor reached it (never the replacement, and never twice), and stopping a stream responds immediately instead of waiting out a timeout.
  * Fix: starting two streams at the same instant could take the whole server down - capture startup is now serialized, so a failure affects only the stream that hit it. A stream request arriving while the old Chrome is still shutting down waits its turn instead of launching a second browser against the same profile, and a failed post-cooldown test launch re-enters the cooldown instead of resuming immediate relaunches.
  * Fix: stopping or restarting the server no longer leaves a stray Chrome process behind, and your latest channel health is saved on the way out. Slow-tuning channels can no longer have their browser tab closed out from under them mid-tune by the stale-page cleanup, and page tracking is fully reset at stream end and across browser restarts.
  * Fix: startup and shutdown are better behaved in bad conditions - when its port is already in use, PrismCast logs a clear message and exits instead of appearing to start while serving nothing, a shutdown signal during startup no longer wipes your channel health history, and a hung FFmpeg encode during startup degrades startup instead of hanging the server.
  * Fix: the in-app upgrade button now works - clicking "Start Upgrade" reported an error instead of upgrading on npm and Homebrew installs. Upgrading from the command line was unaffected.
  * Fix: web interface flow is smoother - the deferred-restart prompt now closes and restarts on its own once your streams end, the Channels DVR playlist reload hint appears for every change that affects the playlist (bulk operations and tag management included), and switching between the Config and Channels tabs no longer carries the other tab's subtab into the address bar, which could land a blank panel on back or forward navigation.
  * Fix: channel and configuration edits take effect predictably - configuration saves applied in rapid succession always leave the server running the newest saved state, editing a channel's URL, selector, or profile applies on the next tune instead of being masked for up to a day by a cached encryption probe, and editing a channel back to a variant's predefined values reverts it cleanly instead of leaving stale overrides behind.
  * Fix: profile editing is sturdier...a hand-edited profile that inherits from itself no longer hangs the settings page or the playlist, fields keep their exact text across editing round trips - a value containing an ampersand or markup-like text no longer changes each time the profile is reopened and saved - and imported settings and service packs are checked more carefully, rejecting values that don't match their expected type and stripping stray whitespace and invisible characters from text settings.
  * Fix: channel discovery is more dependable across Sling, HBO Max, DirecTV, Xfinity, Cox, and YouTube TV - a partial lineup read retries instead of being marked complete, removed channels drop from the cached lineup, a refreshed discovery no longer inherits stragglers from the walk it cancelled, and aborted discoveries settle promptly instead of polling out their clocks.
  * Fix: a channel that names a profile requiring a channel selector it doesn't define no longer has its choice silently replaced - a warning names the substitution at tune time.
  * Fix: HDHomeRun emulation plays nicer at the edges - the last available tuner is no longer wrongly rejected with an "all tuners in use" error when you're at the maximum number of concurrent streams, and an ampersand or angle bracket in your friendly name no longer breaks Plex's tuner discovery, so names like "Living Room & Office" work.
  * Fix: service management on Linux is more dependable - `prismcast service install --force` restarts a running service instead of leaving the old process in place, installing as a systemd service from a path containing a space generates a working service file, and the stale-path check reads both old and new service files.
  * Housekeeping.

## 1.10.3 (2026-05-17)
  * Improvement: native HLS streaming now applies to a much richer set of site types - if a site delivers unencrypted live HLS, PrismCast captures it natively, including local TV station live cams and pages with embedded third-party players, dramatically expanding the set of channels that stream at higher quality with lower CPU usage.
  * Improvement: channel health tooltip is now phrased as a full last-tune sentence for at-a-glance readability.
  * Fix: `prismcast upgrade` on Windows now runs the install step in a detached helper process, so installations where PrismCast runs as a service (or is set to auto-restart) complete cleanly instead of failing on locked files or stalling after the restart.
  * Fix: rare process-exit crash on Windows when the startup version check times out.
  * Fix: stale PID files no longer trigger "another PrismCast instance is already running" errors after reboots, crashes, or container restarts.
  * Housekeeping.

## 1.10.2 (2026-05-14)
  * Fix: HBO Max tuning updated for HBO's recent site restructure - live channels are now read from the new consolidated /channels hub instead of the old homepage menu navigation.
  * Improvement: Hulu's intermittent "Who's Watching?" profile selector is now dismissed automatically during tuning and channel discovery, so accounts with multiple profiles no longer get stuck on the picker overlay when Hulu re-prompts for profile selection across sessions.
  * Improvement: the default browser extension init timeout is now 3 seconds, giving slower machines more headroom before stream startup considers the capture pipeline failed.
  * Housekeeping.

## 1.10.1 (2026-05-10)
  * Housekeeping.

## 1.10.0 (2026-05-10)
  * Improvement: Fox local affiliate channels are easier to set up and more reliable - PrismCast now detects your local Fox affiliate automatically on the first tune and remembers it for future tunes, so you don't have to look up your market's call sign yourself. Each tune is also verified to match the requested channel, and if you'd rather use a different local affiliate, you can edit the channel's selector to your preferred call sign.
  * Improvement: native HLS streaming now covers more providers - PrismCast can bypass screen capture for services that deliver media-only HLS playlists (no separate master manifest) by inferring codec details from the first segment, expanding the set of channels that stream at higher quality with lower CPU usage.
  * Improvement: HLS stream resilience for token-protected streams - when a provider's HLS manifest URL embeds an authentication token (in the path or as a query parameter) that expires mid-stream, PrismCast now refreshes the manifest with a fresh token instead of stalling on dead segment URLs, keeping native HLS streams alive across longer recordings.
  * Improvement: service management hardening - `install`, `start`, `stop`, `restart`, and `uninstall` commands are now fully asynchronous and no longer block the CLI during multi-second platform operations, and error messages surface the underlying tool's stderr text instead of a generic "Command failed" line. On Windows, the service launcher was rewritten to a single PowerShell script with stdout and stderr redirected to the data directory, eliminating a class of shell-quoting hazards in argument handling.
  * Improvement: persistence framework expansion - atomic writes with automatic backup recovery now apply across every configuration file (channels, profiles, health, and config), schema migrations are versioned and audited, and a cross-store consistency probe catches and repairs orphaned references at startup.
  * Improvement: configurable Channels DVR port - if your Channels DVR runs on a non-default port, you can now set it from the Advanced settings tab. PrismCast continues to auto-discover the DVR's host address; only the port is configurable.
  * Fix: profile saves applied in rapid succession now both apply correctly without one overwriting the other.
  * Fix: predictive pretuning now respects your service filter - channels you've hidden are skipped, keeping browser resources focused on your active lineup.
  * Fix: user-set channel numbers and station IDs on local-affiliate variants are now preserved across upgrades.
  * Fix: channel tags and guide titles containing quote or backslash characters no longer break the generated M3U playlist - attribute values are now properly escaped at every write site.
  * Housekeeping.

## 1.9.0 (2026-04-19)
  * New feature: M3U playlist tags and guide metadata - the playlist now includes `group-title` attributes from your channel tags, enabling automatic channel grouping in Channels DVR and other M3U consumers. Guide metadata (`tvg-id`, `tvg-name`, `tvg-logo`) is embedded for richer channel identification. Tags preserve the exact casing you entered.
  * New feature: informed channel creation - adding a custom channel now shows matching predefined channels as suggestions and warns when your active service filter would prevent the new channel from appearing.
  * Improvement: static page channels are now fully supported in the M3U playlist and HDHomeRun lineup.
  * Improvement: configuration persistence now uses atomic writes with automatic backup and recovery, so your settings are always safely saved.
  * Improvement: service selection indicators and channel override badges on the channels tab.
  * Improvement: provider terminology unified as service throughout the interface for a cleaner, more consistent experience.
  * Improvement: Windows service installation now uses a structured file-based task definition for more reliable installs and uninstalls.
  * Fix: Fox local affiliate service selection not persisting across restarts.
  * Housekeeping.

## 1.8.0 (2026-04-02)
  * New feature: channel tags - organize channels into groups like "sports", "news", "hbo", or "starz" for filtered playlists and channel management. Tags can be created, renamed, and deleted from the Manage Tags modal, assigned to channels via Quick Actions or inline editing, and used to filter the playlist with `?tag=` query parameters. Predefined channels ship with tags pre-assigned, including premium brand tags (HBO, Showtime, Starz) for subscription-based filtering. When the tag column filter is active, a playlist hint icon appears with the corresponding Channels DVR playlist URL ready to copy.
  * New feature: capture codec selection - control which codecs are eligible for browser capture. HEVC is used by default when GPU hardware encoding is available; H.264 is always enabled as the universal baseline. Users who experience issues with HEVC can disable it from the streaming settings.
  * Improvement: expanded predefined channel coverage.
  * Fix: Fox local affiliate channels defaulting to Cox instead of fox.com as the canonical provider.
  * Housekeeping.

## 1.7.0 (2026-03-27)
  * New feature: hardware-accelerated HEVC capture - when PrismCast detects that Chrome is using GPU-accelerated rendering, it automatically captures in HEVC/H.265 instead of H.264, delivering higher quality at lower bitrates with significantly reduced CPU usage. No configuration needed - detection and switching are fully automatic and seamless.
  * New feature: Cox Contour TV provider support with channel discovery. Thanks to @babsonnexus for the collaboration.
  * New feature: Browse Channels - a new wizard on the channels tab lets you discover and manage channels by provider. Select a provider, see all available channels with their current status (new, active, available via another provider), and add, switch, or remove channels in bulk. Channel logos are displayed using artwork from your Channels DVR library.
  * New feature: Provider Setup - a guided first-run wizard walks you through selecting your streaming providers, signing in, and building your initial channel lineup. Automatically appears on first visit and can be re-run anytime.
  * New feature: inline editing for channel numbers and station IDs - click any Number or Station ID cell in the channels table to edit it in place. Changes save on Enter or when you click away, and Escape cancels.
  * New feature: auto-number channels - assign sequential channel numbers to all visible channels based on the current sort order, or clear all channel numbers at once. Found in the Quick Actions menu.
  * New feature: per-channel HDHomeRun/Plex lineup control - choose which channels appear in the HDHomeRun lineup for Plex on a per-channel basis. A new opt-in HDHR column in the channels table provides inline checkboxes for quick toggling, and a bulk toggle in Quick Actions lets you include or exclude all channels at once. The add/edit channel form also includes the setting under Advanced Options. Channels excluded from the HDHR lineup remain available in the M3U playlist for Channels DVR.
  * Improvement: webUI improvements and refinements.
  * Improvement: resolution degradation detection and log message refinements.
  * Improvement: Hallmark site provider entries removed - Hallmark no longer offers direct streaming from their website. Hallmark, Hallmark Family, and Hallmark Mystery remain available through all TV provider variants (Cox, DirecTV, Hulu, Spectrum, Xfinity, YouTube TV).
  * Fix: provider filter not applied to predefined variant options in the channels tab dropdown.
  * Fix: user-set channel numbers on predefined channels now correctly appear when a non-default provider is selected.
  * Fix: filtered-out provider options in the provider dropdown no longer appear when a user customizes a predefined channel.
  * Housekeeping.

## 1.6.0 (2026-03-15)
  * New feature: Xfinity Stream provider support. Note: Xfinity's player is slow to initialize and tune - expect 15-30 seconds for channel changes. This is a limitation of the Xfinity Stream web player, not PrismCast. I'm exploring improvements for the future, but no promises - this is as good as it gets for now.
  * New feature: native HLS streaming - PrismCast automatically detects when a provider delivers non-DRMed HLS and bypasses screen capture entirely, consuming the stream directly for higher quality with lower CPU usage. Known to work with the A&E family (A&E, History, Lifetime), BET, C-SPAN, the Food Network family (Discovery, Food Network, HGTV, OWN, TLC, Travel, and others), Fox One, Fox Sports, VH1, and more. DRM-protected providers automatically fall back to screen capture.
  * New feature: preroll immediate response - HLS clients can receive video within seconds of a tune request rather than waiting for the full stream initialization to complete.
  * New feature: predictive channel pretuning - PrismCast reads the Channels DVR programming schedule and pretunes upcoming channels before recordings start, reducing tune latency to near zero.
  * New feature: dismiss intermittent site modals that block video playback.
  * New feature: video resolution degradation detection and recovery.
  * New feature: Docker Intel GPU hardware acceleration - containers with an Intel GPU can offload video processing from the CPU, significantly reducing CPU usage. Thanks to @ajvolin for the initial work and @bnhf for the contribution.
  * Improvement: native proxy upstream metadata propagation for HLS discontinuity, SCTE-35 cues, and program date-time.
  * Improvement: track-aware segment health monitoring with provider-specific thresholds.
  * Improvement: video readiness enhancements with per-domain timeout, offscreen scrolling, and diagnostic logging.
  * Improvement: increased granularity of login indicators.
  * Improvement: cross-platform Chrome process cleanup via PID file instead of pkill/pgrep.
  * Improvement: Sling TV precache resilience for slow connections.
  * Improvement: additional Sling TV channel definitions.
  * Improvement: Hulu local affiliate tuning skips the guide grid when precaching is enabled, reducing first-tune latency.
  * Fix: channels tab provider dropdown now correctly reflects the provider filter instead of showing filtered-out providers.
  * Fix: C-SPAN tuning failures caused by preroll ads and offscreen video.
  * Fix: display detection on minimized Chrome windows and tab replacement compositor stability.
  * Fix: prevent terminated streams from persisting in the dashboard.
  * Fix: decrement resume segment index to prevent Channels DVR from dropping the last completed segment.
  * Housekeeping: prevent multiple server instances from running simultaneously.
  * Housekeeping: shutdown resiliency improvements.
  * Housekeeping.

## 1.5.2 (2026-03-01)
  * Improvement: expanded Spectrum TV predefined channel coverage.
  * Housekeeping.

## 1.5.1 (2026-03-01)
  * New feature: Spectrum TV provider support inclusive of local affiliates. Thanks to @scottuf for the collaboration.
  * Improvement: added 40+ DirecTV Stream (thanks to @mackid1993) and Sling channel variants (thanks to @bnhf), including local affiliate support for DirecTV Stream.
  * Improvement: webUI refinements - consolidated Quick Actions menu with live toggle counts for predefined channel scopes, bulk provider assignment, and a channel summary showing predefined and user channel breakdown.
  * Housekeeping.

## 1.5.0 (2026-02-28)
  * New feature: DirecTV Stream provider support. Thanks to @kineticmac for the collaboration.
  * New feature: sortable columns and optional columns on the channels tab - click any column header to sort, and use the column picker to show or hide Number, Station ID, Profile, and Selector columns. Preferences persist across sessions. **Note: your preferred sort will determine how the playlist is ordered for Channels DVR by default.**
  * New feature: channel health and provider login indicators on the channels tab - green/red dots show last tune status per channel, and provider badges indicate verified authentication.
  * New feature: channel lineup precaching at startup - provider guide data can be optionally fetched in the background so channel discovery is instant on first tune. Precaching only helps speed up the first tune of a channel on a given provider.
  * New feature: bulk actions dropdown on the channels tab for toggling predefined channels by scope - all, Pacific variants only, or East variants only.
  * New feature: user-defined provider profiles - add support for any streaming site without waiting for a builtin update. A step-by-step builder wizard guides you through profile creation, live CSS selector testing verifies your configuration against the real site, and shareable provider packs let you export and import complete provider setups.
  * Improvement: the playlist endpoint now accepts optional `?sort=` and `?direction=` query parameters to override the saved sort order per request without changing the saved preference. Thanks to @bnhf for the inspiration.
  * Improvement: expanded predefined channel coverage across providers, with automatic Pacific timezone variant generation. Thanks to @bnhf for the collaboration.
  * Improvement: detect and fix stale service paths after upgrades - `service start` and `service restart` auto-regenerate the service file when paths change, and `service status` warns about mismatches.
  * Improvement: profile-level scroll options for sites like Disney+ that lazy-load page content.
  * Improvement: webUI performance refinements.
  * Improvement: channel selector autocomplete now suggests all available channels from provider discovery, with fuzzy URL matching and "Did you mean?" hints for common domain variants.
  * Housekeeping: provider optimizations and refinements.
  * Housekeeping.

## 1.4.2 (2026-02-21)
  * Improvement: Hulu tuning refinements.
  * Improvement: channels tab modernization and refinements.
  * Housekeeping: reorganized API Reference with navigation index and expanded endpoint documentation.
  * Housekeeping: accessibility improvements.

## 1.4.1 (2026-02-20)
  * Improvement: webUI refinements.
  * Fix: static page profiles (e.g., Weatherscan) no longer trigger false recovery loops from the playback monitor searching for a nonexistent video element.
  * Fix: detect stale capture pipelines that stop producing segments entirely, even when the video element appears healthy.
  * Housekeeping.

## 1.4.0 (2026-02-19)
  * New feature: Hulu direct tuning - channels now cache on first tune for faster subsequent tunes.
  * New feature: `upgrade` command for CLI and web UI - detects your install method (npm, Homebrew, Docker) and runs the appropriate upgrade.
  * New feature: optionally include channel numbers in the M3U playlist for Channels DVR.
  * New feature: configurable data, Chrome profile, and log file paths via `--data-dir`, `--chrome-data-dir`, and `--log-file` CLI flags and environment variables, with a new `--list-env` option to list all available settings.
  * Improvement: smoother stream continuity and resiliency across playback recovery boundaries.
  * Improvement: cleaner audio transitions when switching between channels.
  * Improvement: more flexible site profile system for channel matching, fullscreen handling, and overlay suppression.
  * Improvement: broader compatibility with additional streaming site layouts.
  * Improvement: Docker entrypoint supports custom data, Chrome, and log directories via environment variables for flexible volume mount configurations.
  * Improvement: additions and refinements to predefined channels.
  * Fix: provider playlist filter now correctly honors user-specified include and exclude selections.
  * Housekeeping.

## 1.3.4 (2026-02-16)
  * Improvement: documentation updates.
  * Improvement: give Chrome additional time to shutdown gracefully to prevent profile database corruption in Docker volumes.
  * Housekeeping.

## 1.3.3 (2026-02-16)
  * Improvement: the playlist endpoint now supports multi-provider and exclude filters (e.g., `?provider=yttv,sling` or `?provider=-hulu`) with input validation.
  * Improvement: refreshed the PrismCast server home page documentation.
  * Improvement: defensively clean up after Chrome on startup and shutdown.
  * Housekeeping.

## 1.3.2 (2026-02-15)
  * Improvement: when possible, directly tune URLs for HBO Max, Sling TV, and YouTube TV to skip guide navigation on repeat tunes.
  * Improvement: our stream health monitoring now regularly checks to ensure the stream remains fullscreened, and attempts to correct it if it's not.
  * Improvement: improved MPEG-TS ATSC transport stream compatibility for Plex HDHomeRun integration.
  * Improvement: webUI refinements.
  * Fix: saving settings was wiping the disabled channel list, provider filter, and HDHomeRun device ID.
  * Housekeeping.

## 1.3.1 (2026-02-14)
  * Improvement: when channel selection fails, logs available channel names from the provider's guide to help users identify the correct channel selector value for user-defined channels.
  * Improvement: YouTube TV channel matching now handles parenthetical suffix variants and additional PBS affiliate names.
  * Fix: channel selection failures now abort the stream instead of silently serving the wrong channel.
  * Fix: web UI regression.
  * Housekeeping.

## 1.3.0 (2026-02-14)
  * New feature: Fox.com provider support.
  * New feature: Sling TV provider support with automatic local affiliate resolution for broadcast networks.
  * New feature: provider filtering. Choose which subscription services are active in your environment and filter channels accordingly.
  * Improvement: streaming startup and playback recovery performance optimizations.
  * Improvement: stream resiliency and recovery improvements.
  * Improvement: additions and refinements to predefined channels.
  * Improvement: UI refinements.
  * Housekeeping.

## 1.2.1 (2026-02-08)
  * New feature: HBO Max provider support.
  * New feature: YouTube TV provider support with automatic local affiliate resolution for broadcast networks and PBS.
  * New feature: proactive page reload for sites with continuous playback limits (e.g., NBC.com).
  * Fix: false positive dead capture detection on lower quality presets causing continuous tab replacement loops.
  * Housekeeping.

## 1.2.0 (2026-02-07)
  * New feature: Homebrew tap for macOS installation (`brew install hjdhjd/prismcast/prismcast`). Upgrade it like any Homebrew package after that.
  * New feature: Automated Docker builds based on the contributions of @bnhf. Latest official release can always be installed from: `docker pull ghcr.io/hjdhjd/prismcast:latest`.
  * New feature: Hulu support.
  * Improvement: DisneyNOW, Hulu, Sling, and additional channels and providers added.
  * Improvement: The channels tab has been rethought to handle multiple provider types. Now you can decide which provider you'd like to use for which channel, or override them all with a user-defined channel if you prefer. **Note: I would strongly encourage users to embrace the defaults and not create user-defined channels unless they are necessary in your environment. The predefined channels represent what is tested and will be maintained. If you've defined channels previously that are now built into PrismCast, I would encourage you to streamline your environment and delete the user-defined channel and use the appropriate builtin version. You don't have to do this...but it will make your quality of life better as PrismCast evolves and your user-defined channels don't keep up with PrismCast's updates.**
  * Improvement: UI refinements.
  * Behavior change: native capture mode is now disabled due to a Chrome bug that produces corrupt output after a few minutes. Hopefully Chrome addresses this in the future and I can make this available again.
  * Housekeeping.

## 1.1.0 (2026-02-03)
  * New feature: ad-hoc URL streaming via `/play` endpoint. Stream any URL without creating a channel definition.
  * New feature: Docker and LXC container support with prebuilt images, VNC/noVNC access, and Docker Compose configuration, courtesy of @bnhf.
  * Improvement: streaming startup performance optimizations.
  * Improvement: channel profile additions and refinements.
  * Improvement: webUI improvements.
  * Housekeeping.

## 1.0.12 (2026-02-01)
  * New feature: HDHomeRun emulation for Plex integration. PrismCast can now appear as a virtual HDHomeRun tuner, allowing Plex to discover and record channels directly.
  * New feature: predefined channel enable/disable controls with bulk toggle.
  * Improvement: streamlined channels tab with consolidated toolbar, import dropdown, and channel selector suggestions for known multi-channel sites.
  * Improvement: additions and refinements to predefined channels and site audodetection presets.
  * Improvement: additions and refinements to the PrismCast API.
  * Improvement: refinements to the active streams panel.
  * Improvement: smoother stream recovery with HLS discontinuity markers.
  * Housekeeping.

## 1.0.11 (2026-01-27)
  * Housekeeping.

## 1.0.10 (2026-01-26)
  * Housekeeping.

## 1.0.9 (2026-01-26)
  * Housekeeping.

## 1.0.8 (2026-01-25)
  * Improvement: version display refinements.
  * Housekeeping.

## 1.0.7 (2026-01-25)
  * New feature: version display in header with update checking and changelog modal.
  * Improvement: startup and shutdown robustness.
  * Fix: channel duplication when creating override channels.
  * Fix: double punctuation in error log messages.
  * Fix: active streams table spacing.
  * Housekeeping.

## 1.0.6 (2026-01-25)
  * New feature: display channel logos from Channels DVR in the active streams panel.
  * New feature: profile reference documentation UI with summaries in the dropdown.
  * Improvement: active streams panel styling and font consistency.
  * Improvement: graceful shutdown handling.
  * Fix: monitor status emit race conditions and duplicate emits.

## 1.0.5 (2026-01-24)
  * Housekeeping.

## 1.0.4 (2026-01-24)
  * Housekeeping.

## 1.0.3 (2026-01-24)
  * Housekeeping.

## 1.0.2 (2026-01-24)
  * Fix stale SSE status updates after tab reload.
  * Housekeeping.

## 1.0.1 (2026-01-24)
  * Housekeeping.

## 1.0.0 (2026-01-24)
  * Initial release.
