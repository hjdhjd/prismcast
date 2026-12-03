/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * content.ts: Tab content HTML generators for the PrismCast landing page.
 */
import { CHANNELS_SUBTABS, CONFIG_SUBTABS } from "./tabGroups.shared.ts";
import { REACTIVITY_BADGES, RESTART_TIMING } from "../config/vocabulary.ts";
import { collectPendingSettings, generateAdvancedTabContent, generateChannelSummary, generateChannelToolbar, generateChannelsPanel, generateCustomProfilesPanel,
  generateProfileToolbar, generateProfileWizardModal, generateServicesPanel, generateSettingsFormFooter, generateSettingsTabContent } from "../config/index.ts";
import { escapeHtml, html, joinMarkup } from "../../utils/index.ts";
import { ACTIONS } from "../clientActions.shared.ts";
import { CONFIG } from "../../config/index.ts";
import { LOG_LEVEL_FILTERS } from "../logs.shared.ts";
import type { Markup } from "../../utils/index.ts";
import { SAVE_SETTINGS_LABEL } from "../config/vocabulary.shared.ts";
import { generateWizardModal } from "../components.ts";
import { getEnvOverrides } from "../../config/userConfig.ts";
import { getProviderModuleInfo } from "../../browser/channelSelection.ts";

// The heading row of each API Reference table, its endpoint column sized by the stylesheet, so every table sets its columns alike.
const ENDPOINT_TABLE_HEAD = html("<tr><th class=\"endpoint\">Endpoint</th><th>Description</th></tr>");

/**
 * Generates the Backup subtab content with download and import functionality for both settings and channels.
 * @returns HTML content for the Backup subtab panel.
 */
function generateBackupPanel(): Markup {

  // The import note reads the same in every mode: an import applies each setting as a save would, so it names the settings that wait for a restart by the
  // restart badge's label and timing phrase, the words every other restart promise on the page composes from.
  const importNote = "Imported settings apply when the import completes, except those marked " + REACTIVITY_BADGES.restart.label + ", which take effect " +
    RESTART_TIMING + ".";

  /* A card for each backup, Settings Backup and Channels Backup, each holding its download and its import under their headings and their paragraphs, then its
   * acts on one line, the download tinted and the import plain. Each import's file input stays hidden, its button pressing it on the person's behalf.
   */
  return joinMarkup([

    // Panel description.
    "<p class=\"settings-panel-description\">Export and import settings and channel data. See the ",
    "<a href=\"#help\">Backup and Migration</a> section in the Help tab for details on what is included, what is not, and how to migrate to ",
    "a new machine.</p>",
    "<div class=\"backup-cards\">",

    // Settings backup card.
    "<div class=\"backup-card card\">",
    "<h2>Settings Backup</h2>",
    "<h3>Download Settings</h3>",
    "<p>Download your current settings as a JSON file. This includes all settings, your service order with its anchors and automatic logins, the channels you ",
    "disabled, and the table's columns and sort, but does not include channel definitions.</p>",
    "<h3>Import Settings</h3>",
    html("<p>Import a previously saved settings file. ", escapeHtml(importNote), "</p>"),
    "<div class=\"backup-acts\">",
    html("<button type=\"button\" class=\"btn btn-tinted\" data-click-action=\"", ACTIONS.exportConfig, "\">Download Settings</button>"),
    html("<button type=\"button\" class=\"btn btn-secondary\" data-click-action=\"", ACTIONS.triggerSettingsImport, "\">Import Settings</button>"),
    html("<input type=\"file\" id=\"import-settings-file\" accept=\".json\" data-change-action=\"", ACTIONS.importConfig, "\" hidden>"),
    "</div>",
    "</div>",

    // Channels backup card.
    "<div class=\"backup-card card\">",
    "<h2>Channels Backup</h2>",
    "<h3>Download Channels</h3>",
    "<p>Download your channel definitions as a JSON file. This includes the channels you added, your changes to predefined channels, and each channel's source order, ",
    "switches and anchors.</p>",
    "<h3>Import Channels</h3>",
    "<p>Import channel definitions from a previously saved file. This will <strong>replace all existing user channels</strong>, and their source orders when the file ",
    "holds them.</p>",
    "<div class=\"backup-acts\">",
    html("<button type=\"button\" class=\"btn btn-tinted\" data-click-action=\"", ACTIONS.exportChannels, "\">Download Channels</button>"),
    html("<button type=\"button\" class=\"btn btn-secondary\" data-click-action=\"", ACTIONS.triggerChannelsImport, "\">Import Channels</button>"),
    html("<input type=\"file\" id=\"import-channels-file\" accept=\".json\" data-change-action=\"", ACTIONS.importChannels, "\" hidden>"),
    "</div>",
    "</div>",
    "</div>"
  ], "\n");
}

/**
 * Generates the Help tab content with updating instructions, backup and migration guidance, display and resolution requirements, platform notes,
 * troubleshooting, and known limitations.
 * @returns HTML content for the Help tab.
 */
export function generateHelpContent(): string {

  const slowProviderLabels = getProviderModuleInfo().filter((p) => p.noDirectTuneOptimization).map((p) => escapeHtml(p.label)).sort();

  return [

    // Updating PrismCast.
    "<div class=\"section\">",
    "<h3>Updating PrismCast</h3>",
    "<p>Settings and channel configurations are preserved across updates.</p>",
    "<h4>Homebrew (macOS)</h4>",
    "<pre>brew upgrade prismcast\nprismcast service restart</pre>",
    "<h4>npm</h4>",
    "<pre>npm install -g prismcast\nprismcast service restart</pre>",
    "<h4>Docker</h4>",
    "<p>Pull the latest image and recreate the container. If using Watchtower, updates are applied automatically.</p>",
    "<pre>docker pull ghcr.io/hjdhjd/prismcast:latest\ndocker compose up -d</pre>",
    "</div>",

    // Backup and Migration.
    "<div class=\"section\">",
    "<h3>Backup and Migration</h3>",
    "<p>PrismCast stores all user data in a single directory (default: <code>~/.prismcast</code>). The files that matter for backup are:</p>",
    "<ul>",
    "<li><strong>config.json</strong> &mdash; Server settings (port, browser options, streaming, playback, etc.).</li>",
    "<li><strong>channels.json</strong> &mdash; User-defined channels and predefined channel enable/disable state.</li>",
    "<li><strong>profiles.json</strong> &mdash; Custom site profiles and domain mappings.</li>",
    "</ul>",
    "<h4>Using the Web UI</h4>",
    "<p>Go to <a href=\"#config/backup\">Configuration &rarr; Backup</a> to download and import settings and channels as JSON files. ",
    "This is the easiest way to back up before an upgrade or transfer to another machine.</p>",
    "<h4>Manual Backup</h4>",
    "<p>Copy the data directory (<code>~/.prismcast</code>) or just the three JSON files listed above. To restore, place them in the data ",
    "directory on the new machine and restart PrismCast. Docker users should ensure their container's data directory volume is backed up.</p>",
    "<h4>What Is Not Included</h4>",
    "<p><strong>Service login sessions</strong> and the logins Chrome saved are stored in Chrome's profile data, not in the configuration files, so the ",
    "downloads on the Backup page do not carry them. A copy of the whole data directory carries them, because Chrome's profile folder is inside it by ",
    "default. After migrating with the downloads alone, you will need to log in again to each TV provider through the browser. ",
    "The <code>health.json</code> file (channel health ",
    "and login state indicators, the resolution each channel has delivered, and the records of automatic login attempts) is also not exported, so a ",
    "new machine starts without the automatic login records, and the indicators and resolutions return as channels are tuned.</p>",
    "</div>",

    // Display and Resolution.
    "<div class=\"section\">",
    "<h3>Display and Resolution</h3>",
    "<p>PrismCast declares the surface each capture renders at and captures that rendered surface, so <strong>a capture matches the resolution its channel ",
    "delivers, up to the quality preset, and the size of your display plays no part</strong>. A channel PrismCast hasn't seen yet captures at the preset, as ",
    "does every channel when Always Capture at Preset is on, and a 1080p preset caps a capture at 1920&times;1080 on a small laptop screen exactly as it does ",
    "on a large monitor.</p>",
    "<p>Chrome still needs a display to render into, and its window is whatever size you last left it. A display or a window smaller than the selected preset ",
    "changes nothing about the recording's resolution &mdash; the one moment the window's size shows up in a recording is described just below.</p>",
    "<p>While a screen-captured channel is streaming, the Chrome window stays minimized. Capture reads the surface PrismCast declares for the page rather than ",
    "the window on your desktop, so the window has no part in the recording. PrismCast never brings that window forward or changes which tab is selected ",
    "outside a login. If you restore the window and click a capture tab yourself, that stream records the window's view ",
    "of that page for about a second, until PrismCast re-issues the capture surface, so a window smaller than the preset shows a briefly clipped second in that ",
    "recording. The window comes on screen only while you log in to a service, and PrismCast minimizes it again once you finish. ",
    "While PrismCast reads a service's channel guide (at startup, when Chrome restarts, about every six hours while nothing is streaming, when you pick a service in ",
    "Service Setup, after you finish logging in to a service, and when the channel browser asks), it does so in a tab of the same Chrome window, opened in the ",
    "background: the window stays minimized, the tab you had selected stays selected, and the tab closes when the read completes.</p>",
    "<h4>Headless Servers</h4>",
    "<p>macOS works without a physical monitor. Windows and Linux servers without a display need an <strong>HDMI dummy plug</strong> or a ",
    "<strong>virtual display adapter</strong> to provide a display resolution for Chrome to render into.</p>",
    "<h4>Remote Access</h4>",
    "<p>macOS Screen Sharing and VNC work correctly. <strong>Windows Remote Desktop (RDP) does not work</strong> &mdash; RDP creates a virtual display ",
    "with different properties that interfere with Chrome's rendering. Use VNC or connect a physical display on Windows.</p>",
    "</div>",

    // Platform Notes.
    "<div class=\"section\">",
    "<h3>Platform Notes</h3>",
    "<h4>macOS</h4>",
    "<p>Chrome on macOS uses GPU hardware acceleration for video encoding, providing the best capture performance. After installing Node.js, go to ",
    "<strong>System Settings &rarr; Privacy &amp; Security &rarr; App Management</strong> and allow Node.js. Use Screen Sharing or VNC for remote access ",
    "to the PrismCast machine.</p>",
    "<h4>Windows</h4>",
    "<p>Install PrismCast as a service with <code>prismcast service install</code>. See Remote Access above for display capture requirements.</p>",
    "<h4>Linux / Docker</h4>",
    "<p>Docker containers support <strong>Intel GPU hardware acceleration</strong> when an Intel GPU with Quick Sync Video is available on the host. ",
    "Pass the GPU device to the container (<code>--device /dev/dri:/dev/dri</code>) for significantly lower CPU usage. The container auto-detects ",
    "the GPU and configures acceleration automatically. Without a GPU, the container falls back to software rendering. Access the browser via VNC ",
    "to log in &mdash; Docker containers expose noVNC at port 6080.</p>",
    "</div>",

    // Troubleshooting. The table sits in the shared scroll box, which scrolls it sideways at phone width rather than widening the page.
    "<div class=\"section\">",
    "<h3>Troubleshooting</h3>",
    "<div class=\"table-scroll\">",
    "<table>",
    "<tr><th>Problem</th><th>Cause</th><th>Solution</th></tr>",
    "<tr>",
    "<td>\"Browser offline\" or \"Browser is not connected\"</td>",
    "<td>An existing Chrome process is running.</td>",
    "<td>Quit all Chrome instances, then restart PrismCast.</td>",
    "</tr>",
    "<tr>",
    "<td>\"All tuners in use\" despite no active streams</td>",
    "<td>Stale stream state.</td>",
    "<td>Restart PrismCast service.</td>",
    "</tr>",
    "<tr>",
    "<td>Chrome won't open for login</td>",
    "<td>Running headless or as a service.</td>",
    "<td>Access the PrismCast machine via VNC or Screen Sharing to finish logging in.</td>",
    "</tr>",
    "<tr>",
    "<td>macOS blocks Node.js after install</td>",
    "<td>App Management security gate.</td>",
    "<td>System Settings &rarr; Privacy &amp; Security &rarr; App Management &rarr; Allow Node.js.</td>",
    "</tr>",
    "<tr>",
    "<td>Port conflict (address in use)</td>",
    "<td>Another service using port " + String(CONFIG.server.port) + ".</td>",
    "<td>Stop the conflicting service, or change the port in <a href=\"#config/settings\">Configuration</a>.</td>",
    "</tr>",
    "<tr>",
    "<td>Slow first tune (~5&ndash;10 seconds)</td>",
    "<td>Guide-based services may need to search their channel grid on the first tune.</td>",
    "<td>This is normal. Subsequent tunes of the same channel are faster due to caching. PrismCast also reads the guides of the services you use in the ",
    "background after Chrome starts and about every six hours while nothing is streaming, which makes first tunes faster too.</td>",
    "</tr>",
    "<tr>",
    "<td>\"Channel not found\" or wrong channel plays</td>",
    "<td>The Channel Selector value does not match the service's guide entry.</td>",
    "<td>Check the log for available channel names. The expected format varies by service &mdash; some use display names, ",
    "others use internal codes.</td>",
    "</tr>",
    "<tr>",
    "<td>Channel worked before but now fails to tune</td>",
    "<td>TV provider session expired.</td>",
    "<td>Log in again from the alert at the top of the page, or from the channel's login icon on the <a href=\"#channels\">Channels tab</a>. ",
    "Sessions expire periodically on the provider's end.</td>",
    "</tr>",
    "<tr>",
    "<td>A tune fails because the channel plays only on the account's home network</td>",
    "<td>The provider allows that channel only on the network tied to your account, and PrismCast is running on a different one. Away from that network, the channel ",
    "list leaves these channels out.</td>",
    "<td>Run PrismCast on that network, or choose another service for the channel. Logging in again does not help.</td>",
    "</tr>",
    "<tr>",
    "<td>" + slowProviderLabels.join(" / ") + " tunes take 15&ndash;30 seconds</td>",
    "<td>The web player is inherently slow to initialize.</td>",
    "<td>This is a limitation of the web player, not PrismCast. Each tune requires a full page load of the player.</td>",
    "</tr>",
    "<tr>",
    "<td>A tune stops at a who's watching screen</td>",
    "<td>The account's first profile is locked, or the screen would not clear.</td>",
    "<td>PrismCast picks the account's first profile. Make an unlocked profile the first one in the account, or open any channel of the service with its ",
    "login icon and choose another profile.</td>",
    "</tr>",
    "</table>",
    "</div>",
    "</div>",

    // Known Limitations.
    "<div class=\"section\">",
    "<h3>Known Limitations</h3>",
    "<ul>",
    "<li><strong>Bitrate is a ceiling in variable mode.</strong> Under the default Video Bitrate Mode, variable, the encoder spends up to the configured ",
    "bitrate, so a calm picture uses far less and a busy one fills it. Constant mode holds the configured rate, and Chrome offers it only with a hardware ",
    "encoder on Linux or Windows.</li>",
    "<li><strong>Frame rate follows the source.</strong> If the streaming site delivers 30fps, capture will be 30fps regardless of the configured ",
    "frame rate setting.</li>",
    "<li><strong>No closed captions.</strong> Chrome's capture API does not include caption data. Subtitles are not available in PrismCast streams.</li>",
    "<li><strong>No 4K, HDR, or surround sound for screen-captured channels.</strong> Screen-captured channels deliver H.264 or HEVC video with AAC stereo audio. ",
    "Channels using native HLS streaming deliver the service's original stream quality. Neither mode supports Dolby Vision or Dolby Atmos.</li>",
    "<li><strong>Chrome may drop frames after extended use.</strong> The Chrome encoder can degrade after many hours of continuous operation. PrismCast ",
    "automatically restarts Chrome during idle periods to mitigate this.</li>",
    "<li><strong>Windows virtualization can break capture.</strong> Hyper-V, WSL, and Docker Desktop can interfere with Chrome's capture pipeline. ",
    "Installing PrismCast natively is recommended on Windows.</li>",
    "<li><strong>Fios TV lists the channels you can play.</strong> Some channels carry restrictions, such as ones your subscription does not include or ones ",
    "Verizon makes unavailable to you, and those stay out of the list.</li>",
    "<li><strong>Fios TV's login needs PrismCast running.</strong> Its login lasts at most 30 minutes without one of its pages open, so PrismCast renews it while ",
    "running. A short restart keeps it, and after a longer time off you log in again.</li>",
    "</ul>",
    "</div>"
  ].join("\n");
}

/**
 * Generates the API Reference tab content with endpoint documentation. The index links to each section's heading, which takes the focus a followed link gives
 * it, so the next Tab goes on inside the section, and stays out of the Tab order.
 * @returns HTML content for the API Reference tab.
 */
export function generateApiReferenceContent(): string {

  return [
    "<div class=\"section\">",
    "<p>PrismCast provides a RESTful HTTP API for streaming, management, and diagnostics. Request bodies are JSON of up to 10 MB, and a route that reads a " +
    "body refuses a request without one with status 400.</p>",
    "<div class=\"api-index\">",

    "<div class=\"api-index-group\">",
    "<a href=\"#api-streaming\" class=\"api-index-heading\">Streaming</a>",
    "<span class=\"api-index-desc\">HLS and MPEG-TS video streams.</span>",
    "<a href=\"#api-streaming\"><code>GET /hls/:name/stream.m3u8</code></a>",
    "<a href=\"#api-streaming\"><code>GET /stream/:name</code></a>",
    "<a href=\"#api-streaming\"><code>GET /play</code></a>",
    "</div>",

    "<div class=\"api-index-group\">",
    "<a href=\"#api-playlist\" class=\"api-index-heading\">Playlist</a>",
    "<span class=\"api-index-desc\">M3U playlist for Channels DVR.</span>",
    "<a href=\"#api-playlist\"><code>GET /playlist</code></a>",
    "</div>",

    "<div class=\"api-index-group\">",
    "<a href=\"#api-channels\" class=\"api-index-heading\">Channels</a>",
    "<span class=\"api-index-desc\">Add, edit, import, and toggle channel definitions.</span>",
    "<a href=\"#api-channels\"><code>POST /config/channels</code></a>",
    "<a href=\"#api-channels\"><code>PUT /config/channels/:key</code></a>",
    "<a href=\"#api-channels\"><code>DELETE /config/channels/:key</code></a>",
    "<a href=\"#api-channels\"><code>POST /config/channels/restore</code></a>",
    "<a href=\"#api-channels\"><code>GET /config/channels/export</code></a>",
    "<a href=\"#api-channels\"><code>POST /config/channels/import</code></a>",
    "</div>",

    "<div class=\"api-index-group\">",
    "<a href=\"#api-services\" class=\"api-index-heading\">Services</a>",
    "<span class=\"api-index-desc\">Channel discovery, the service list, and channel source orders.</span>",
    "<a href=\"#api-services\"><code>GET /services/:slug/channels</code></a>",
    "<a href=\"#api-services\"><code>POST /config/service-order</code></a>",
    "<a href=\"#api-services\"><code>POST /config/automatic-ranking</code></a>",
    "<a href=\"#api-services\"><code>POST /config/service-anchors</code></a>",
    "<a href=\"#api-services\"><code>POST /config/automatic-login</code></a>",
    "<a href=\"#api-services\"><code>GET /config/services-panel</code></a>",
    "<a href=\"#api-services\"><code>PUT /config/channels/:key/sources</code></a>",
    "<a href=\"#api-services\"><code>GET /config/channels/:key/login-panel</code></a>",
    "<a href=\"#api-services\"><code>POST /config/channels/reset-sources</code></a>",
    "<a href=\"#api-services\"><code>POST /config/channels/restore-sources</code></a>",
    "<a href=\"#api-services\"><code>POST /config/channels/services-prompt-closed</code></a>",
    "</div>",

    "<div class=\"api-index-group\">",
    "<a href=\"#api-profiles\" class=\"api-index-heading\">Profiles</a>",
    "<span class=\"api-index-desc\">Custom site profiles and service packs.</span>",
    "<a href=\"#api-profiles\"><code>GET /config/profiles</code></a>",
    "<a href=\"#api-profiles\"><code>POST /config/profiles</code></a>",
    "<a href=\"#api-profiles\"><code>POST /config/profiles/restore</code></a>",
    "<a href=\"#api-profiles\"><code>POST /config/profiles/import</code></a>",
    "<a href=\"#api-profiles\"><code>GET /config/profiles/export</code></a>",
    "</div>",

    "<div class=\"api-index-group\">",
    "<a href=\"#api-auth\" class=\"api-index-heading\">Login</a>",
    "<span class=\"api-index-desc\">TV provider login sessions.</span>",
    "<a href=\"#api-auth\"><code>POST /auth/login</code></a>",
    "<a href=\"#api-auth\"><code>POST /auth/done</code></a>",
    "<a href=\"#api-auth\"><code>POST /auth/dismiss</code></a>",
    "<a href=\"#api-auth\"><code>GET /auth/status</code></a>",
    "</div>",

    "<div class=\"api-index-group\">",
    "<a href=\"#api-management\" class=\"api-index-heading\">Management</a>",
    "<span class=\"api-index-desc\">List channels, view and control active streams.</span>",
    "<a href=\"#api-management\"><code>GET /channels</code></a>",
    "<a href=\"#api-management\"><code>GET /streams</code></a>",
    "<a href=\"#api-management\"><code>DELETE /streams/:id</code></a>",
    "</div>",

    "<div class=\"api-index-group\">",
    "<a href=\"#api-settings\" class=\"api-index-heading\">Settings</a>",
    "<span class=\"api-index-desc\">Save, export, and import server configuration.</span>",
    "<a href=\"#api-settings\"><code>POST /config</code></a>",
    "<a href=\"#api-settings\"><code>GET /config/export</code></a>",
    "<a href=\"#api-settings\"><code>POST /config/import</code></a>",
    "</div>",

    "<div class=\"api-index-group\">",
    "<a href=\"#api-diagnostics\" class=\"api-index-heading\">Diagnostics</a>",
    "<span class=\"api-index-desc\">Health checks, logs, and real-time monitoring.</span>",
    "<a href=\"#api-diagnostics\"><code>GET /health</code></a>",
    "<a href=\"#api-diagnostics\"><code>GET /logs</code></a>",
    "<a href=\"#api-diagnostics\"><code>GET /logs/stream</code></a>",
    "</div>",

    "</div>",
    "</div>",

    // Streaming endpoints. Each endpoint table sits in the shared scroll box, which scrolls it sideways at phone width rather than widening the page.
    "<div class=\"section\">",
    "<h3 id=\"api-streaming\" tabindex=\"-1\">Streaming</h3>",
    "<div class=\"table-scroll\">",
    "<table>",
    ENDPOINT_TABLE_HEAD,
    "<tr>",
    "<td class=\"endpoint\"><code>GET /hls/:name/stream.m3u8</code></td>",
    "<td>HLS playlist for a named channel. Example: <code>/hls/nbc/stream.m3u8</code></td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>GET /hls/:name/init.mp4</code></td>",
    "<td>fMP4 initialization segment containing codec configuration.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>GET /hls/:name/:segment.m4s</code></td>",
    "<td>fMP4 media segment containing audio/video data.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>GET /play</code></td>",
    "<td>Stream any URL without creating a channel definition. Pass the URL as <code>?url=&lt;url&gt;</code>. " +
    "Advanced: <code>&amp;profile=</code> overrides auto-detection, <code>&amp;selector=</code> picks a channel on multi-channel sites, " +
    "<code>&amp;clickToPlay=true</code> clicks the video to start playback, <code>&amp;clickSelector=</code> specifies a play button element to click " +
    "(implies clickToPlay).</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>GET /stream/:name</code></td>",
    "<td>MPEG-TS stream for HDHomeRun-compatible clients (e.g., Plex). Remuxes fMP4 to MPEG-TS with codec copy.</td>",
    "</tr>",
    "</table>",
    "</div>",
    "</div>",

    // Playlist endpoints.
    "<div class=\"section\">",
    "<h3 id=\"api-playlist\" tabindex=\"-1\">Playlist</h3>",
    "<div class=\"table-scroll\">",
    "<table>",
    ENDPOINT_TABLE_HEAD,
    "<tr>",
    "<td class=\"endpoint\"><a href=\"/playlist\"><code>GET /playlist</code></a></td>",
    "<td>M3U playlist of all channels in Channels DVR format. Use this URL when adding PrismCast as a custom channel source. " +
    "Optional query parameters: " +
    "<code>?service=</code> keeps the channels whose first source in your order is one of these services, ahead of any source PrismCast tries last because it " +
    "cannot play right now. On its own, it does not change which service a tune uses. " +
    "Examples: <code>?service=yttv</code>, <code>?service=yttv,sling</code>, <code>?service=-hulu</code>. " +
    "<code>?fallback=off</code> tunes each listed channel from the first source in your order alone, with no fallback to another source, so a channel whose first " +
    "source cannot play fails at once with the reason. The playlist lists the same channels with or without it. " +
    "<code>?sort=</code> overrides sort field (<code>name</code>, <code>key</code>, <code>channelNumber</code>, <code>service</code>," +
    "<code>profile</code>, <code>stationId</code>, <code>channelSelector</code>). " +
    "<code>?direction=</code> overrides sort direction (<code>asc</code> or <code>desc</code>). " +
    "<code>?tag=</code> keeps the channels with any of the listed tags, or leaves them out when each starts with <code>-</code>. " +
    "All parameters are optional and can be combined.</td>",
    "</tr>",
    "</table>",
    "</div>",
    "</div>",

    // Channel endpoints.
    "<div class=\"section\">",
    "<h3 id=\"api-channels\" tabindex=\"-1\">Channels</h3>",
    "<p>Channel definitions, import/export, and predefined channel management.</p>",
    "<div class=\"table-scroll\">",
    "<table>",
    ENDPOINT_TABLE_HEAD,
    "<tr>",
    "<td class=\"endpoint\"><code>POST /config/channels</code></td>",
    "<td>Create a new user channel. Body is the channel object (<code>key</code>, <code>name</code>, <code>url</code>, and optional fields). " +
    "Returns a channel table patch and a <code>serviceWarning</code> when the new channel's service isn't on your list.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>PUT /config/channels/:key</code></td>",
    "<td>Save a channel. Body holds its identity fields, and optionally sources, order, off, anchors, automaticRanking, reset and remove. Each entry of " +
    "<code>sources</code> is <code>{ \"channelSelector\": \"\", \"key\": \"nbc-hulu\", \"profile\": \"\", \"url\": \"https://www.hulu.com/live\" }</code>. " +
    "<code>anchors</code> maps a source to <code>true</code> or <code>false</code> as <code>PUT /config/channels/:key/sources</code> takes it. For predefined " +
    "channels, the handler computes a delta against the canonical definition. A top-level <code>url</code>, <code>profile</code> or <code>channelSelector</code> " +
    "is refused.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>PATCH /config/channels/:key</code></td>",
    "<td>Partial update from inline cell edits. Body contains exactly one of <code>channelNumber</code>, <code>hdhrEnabled</code>, <code>stationId</code>, " +
    "or <code>tags</code>. A typed value sets the field; <code>null</code> clears it.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>DELETE /config/channels/:key</code></td>",
    "<td>Delete a user channel. Fails if the key is not a user-defined channel. If a predefined version exists with the same key, the returned patch " +
    "replaces the row with the predefined original.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>POST /config/channels/:key/revert</code></td>",
    "<td>Remove a predefined channel's changes, keeping every source you added.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>POST /config/channels/restore</code></td>",
    "<td>Undo a change to the channels. A channel's delete or revert, the bulk channel numbers, the bulk HDHomeRun lineup, the bulk tags and a tag's delete " +
    "return the change they made in <code>previous</code>, signed text that only this run of PrismCast accepts. Body: <code>{ \"previous\": \"...\" }</code>. " +
    "Each entry returns while nothing has taken its place since, and the answer counts what was restored and what was passed over.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><a href=\"/config/channels/export\"><code>GET /config/channels/export</code></a></td>",
    "<td>Export the channels you added, your changes to predefined channels, and each channel's source order, switches and anchors as a JSON file download.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>POST /config/channels/import</code></td>",
    "<td>Import channels from JSON, replacing all existing user channels, and their source orders when the file holds them.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>POST /config/channels/import-m3u</code></td>",
    "<td>Import channels from M3U playlist. Body: <code>{ \"content\": \"...\", \"conflictMode\": \"skip\" | \"replace\" }</code></td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>POST /config/channels/toggle-predefined</code></td>",
    "<td>Enable or disable a single predefined channel. Body: <code>{ \"key\": \"nbc\", \"enabled\": true }</code>. " +
    "Response includes <code>counts</code> with enabled/total for all, east, and pacific scopes.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>POST /config/channels/bulk-toggle-predefined</code></td>",
    "<td>Enable or disable predefined channels by scope. Body: <code>{ \"enabled\": true, \"scope\": \"all\" | \"pacific\" | \"east\" }</code>. " +
    "Response includes <code>counts</code> with enabled/total for all, east, and pacific scopes.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>POST /config/channels/display-prefs</code></td>",
    "<td>Update channel table display preferences: sort field, sort direction, and visible optional columns. " +
    "Body: <code>{ \"sortField\": \"name\", \"sortDirection\": \"asc\", \"visibleColumns\": [\"channelNumber\", \"stationId\"] }</code>. " +
    "All fields are optional. Persists to config file.</td>",
    "</tr>",
    "</table>",
    "</div>",
    "</div>",

    // Service endpoints.
    "<div class=\"section\">",
    "<h3 id=\"api-services\" tabindex=\"-1\">Services</h3>",
    "<p>Channel discovery, the service list, and channel source orders.</p>",
    "<div class=\"table-scroll\">",
    "<table>",
    ENDPOINT_TABLE_HEAD,
    "<tr>",
    "<td class=\"endpoint\"><code>GET /services/:slug/channels</code></td>",
    "<td>Discover all available channels for a service. Returns a JSON array of channel objects with <code>name</code>, <code>channelSelector</code>, " +
    "and optional <code>affiliate</code> and <code>tier</code> fields. Service slugs: " +
    getProviderModuleInfo().map((p) => "<code>" + escapeHtml(p.slug) + "</code>").sort().join(", ") +
    ". Returns cached results instantly when a prior tune or discovery call has already " +
    "enumerated the lineup. " +
    "A read that would open a second page of a service first shares a background read of it under way, or waits up to 80 seconds for the other page to close. " +
    "Add <code>?refresh=true</code> to ask for a fresh read of the guide rather than the cached lineup; " +
    "the cached lineup is kept until a read succeeds and replaces it. " +
    "When a refresh's walk finds nothing, reads short of the whole lineup or fails, the background read it shares fails, the other page of the service stays open " +
    "past that wait, or PrismCast is shutting down, the refresh answers the cached lineup when there is one, with the response header " +
    "<code>X-PrismCast-Refresh: incomplete</code>. " +
    "While a service is marked as needing a login, nothing is cached and no read of it is running, a read without <code>refresh=true</code> answers an empty list " +
    "at once without walking the guide, and a read that reaches the service's login page answers the same way; each carries the response header " +
    "<code>X-PrismCast-Login: needed</code>, which a refresh that answers the cached lineup carries beside <code>X-PrismCast-Refresh: incomplete</code>. " +
    "A service whose guide lists channels while signed out, as Sling TV's does, is walked instead and answers the channels it read, with that header when the " +
    "read finds it signed out.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>POST /config/service-order</code></td>",
    "<td>Set your services, in rank order. Body: <code>{ \"services\": [\"direct\", \"hulu\", \"yttv\"] }</code>. A service can be on the list only once. An empty " +
    "array means no list is saved, and <code>[\"direct\"]</code> the channel websites alone. Each service the new list adds has its channel guide read at once, even " +
    "while a stream runs. Returns the list as written in <code>services</code>, and a channel table patch of every row whose order moved.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>POST /config/automatic-ranking</code></td>",
    "<td>Turn automatic ranking on or off for every channel that follows it. Body: <code>{ \"enabled\": true }</code>. Refused until your service order is saved. " +
    "Returns a channel table patch of every row whose order moved.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>POST /config/service-anchors</code></td>",
    "<td>Anchor a service, or release it, for every channel that holds no anchor of its own for its source there. Body: <code>{ \"anchored\": true, " +
    "\"service\": \"hulu\" }</code>. An anchored service's sources keep the place your order gives them under automatic ranking. Refused until your service order " +
    "is saved. Returns a channel table patch of every row whose order moved.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>POST /config/automatic-login</code></td>",
    "<td>Turn one service's automatic login on or off. Body: <code>{ \"enabled\": true, \"service\": \"hulu\" }</code>. The service is one whose row on the " +
    "Services tab shows an Automatic login or Automatic TV Everywhere login switch: a service PrismCast can log back in with the password Chrome saved, Channel " +
    "Website or Fox One. Off by default for every service. Returns the Services panel.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>GET /config/services-panel</code></td>",
    "<td>Returns the Services panel.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>PUT /config/channels/:key/sources</code></td>",
    "<td>Save a channel's whole source order, its switches, its anchors and its automatic-ranking choice. Body: <code>{ \"anchors\": { \"nbc\": true }, " +
    "\"automaticRanking\": true, \"off\": [\"nbc-hulu\"], \"order\": [\"nbc-yttv\", \"nbc\"] }</code>. <code>anchors</code> maps a source to <code>true</code> to " +
    "keep it in the place the order gives it under automatic ranking, or to <code>false</code> to let the ranking move it, for each source whose anchor differs from " +
    "its service's on the Services tab, and replaces the channel's anchors of the sources your list holds. <code>automaticRanking</code> is <code>true</code> or " +
    "<code>false</code> for the channel's own choice, or <code>null</code> to follow the Services tab. A field the body leaves out keeps what is stored.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>GET /config/channels/:key/login-panel</code></td>",
    "<td>The login panel a channel's login icon opens, with one row per source the channel can tune. Never cached, because it holds each source's login as it " +
      "stands.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>POST /config/channels/reset-sources</code></td>",
    "<td>Clear every channel's own order, switches and anchors, so each follows the service list. Returns what it cleared in <code>previous</code>, signed " +
    "text for <code>POST /config/channels/restore-sources</code>.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>POST /config/channels/restore-sources</code></td>",
    "<td>Restore the channel orders, switches and anchors a reset cleared. Body: <code>{ \"previous\": \"...\" }</code>, the text the reset returned, " +
    "each channel's entry merging over its current one.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>POST /config/channels/services-prompt-closed</code></td>",
    "<td>Close the prompt the first visit after an upgrade opens, keeping the service list as it is.</td>",
    "</tr>",
    "</table>",
    "</div>",
    "</div>",

    // Profile endpoints.
    "<div class=\"section\">",
    "<h3 id=\"api-profiles\" tabindex=\"-1\">Profiles</h3>",
    "<p>Custom site profiles and service pack distribution. Profiles define how PrismCast interacts with a streaming site. " +
    "Service packs bundle profiles, domain mappings, and optional channels for sharing across instances.</p>",
    "<div class=\"table-scroll\">",
    "<table>",
    ENDPOINT_TABLE_HEAD,
    "<tr>",
    "<td class=\"endpoint\"><code>GET /config/profiles</code></td>",
    "<td>List all user-defined profiles and domain mappings with associated channel counts.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>POST /config/profiles</code></td>",
    "<td>Create or update a user-defined profile with optional domain mappings. Body: <code>{ \"key\": \"myProfile\", " +
    "\"profile\": { \"extends\": \"embeddedPlayer\", ... }, \"domains\": { \"example.com\": { \"profile\": \"myProfile\" } } }</code></td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>DELETE /config/profiles/:key</code></td>",
    "<td>Delete a user-defined profile and its associated domain mappings. Returns what it deleted in <code>previous</code>, signed text for " +
    "<code>POST /config/profiles/restore</code>.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>POST /config/profiles/restore</code></td>",
    "<td>Restore a deleted profile and each domain mapping not taken since. Body: <code>{ \"previous\": \"...\" }</code>, the text the delete returned. " +
    "Refused when a profile of that name exists again.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>POST /config/profiles/import</code></td>",
    "<td>Import a service pack JSON file. Validates profiles, domains, and optional channels. " +
    "Body: <code>{ \"data\": { ... }, \"skipChannels\": false }</code></td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>GET /config/profiles/export</code></td>",
    "<td>Export user profile(s) as a service pack JSON file download. Query params: <code>?profile=key1,key2</code> (required), " +
    "<code>&amp;channels=1</code> (include channels), <code>&amp;domains=0</code> (exclude domains), <code>&amp;name=</code> (pack display name).</td>",
    "</tr>",
    "</table>",
    "</div>",
    "</div>",

    // Authentication endpoints.
    "<div class=\"section\">",
    "<h3 id=\"api-auth\" tabindex=\"-1\">Login</h3>",
    "<div class=\"table-scroll\">",
    "<table>",
    ENDPOINT_TABLE_HEAD,
    "<tr>",
    "<td class=\"endpoint\"><code>POST /auth/login</code></td>",
    "<td>Start login mode for a channel, a service or a URL. Body: <code>{ \"channel\": \"name\" }</code>, <code>{ \"service\": \"tag\" }</code> or " +
    "<code>{ \"url\": \"...\" }</code></td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>POST /auth/done</code></td>",
    "<td>End login mode and close the login browser tab. PrismCast then checks the service's login with a fresh read of its guide or its page and shows the " +
    "result on the page.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>POST /auth/dismiss</code></td>",
    "<td>Dismiss a service's login alert. Body: <code>{ \"service\": \"tag\" }</code>, or <code>{ \"domain\": \"domain\" }</code> for a site no provider owns, such " +
      "as a channel website. A service's row showing that automatic login stopped stays until a login is confirmed, because a dismissal leaves the stop in " +
      "place, while a channel website's row leaves at a dismissal and shows its stop again the next time the site needs a login.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><a href=\"/auth/status\"><code>GET /auth/status</code></a></td>",
    "<td>Get the current login status: whether login mode is active, when it started and the page it opened.</td>",
    "</tr>",
    "</table>",
    "</div>",
    "</div>",

    // Management endpoints.
    "<div class=\"section\">",
    "<h3 id=\"api-management\" tabindex=\"-1\">Management</h3>",
    "<div class=\"table-scroll\">",
    "<table>",
    ENDPOINT_TABLE_HEAD,
    "<tr>",
    "<td class=\"endpoint\"><a href=\"/channels\"><code>GET /channels</code></a></td>",
    "<td>List all channels (predefined + user) as JSON with source, enabled status, and channel metadata.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><a href=\"/streams\"><code>GET /streams</code></a></td>",
    "<td>List all currently active streams with their ID, channel, URL, duration, and status.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>GET /streams/status</code></td>",
    "<td>Server-Sent Events stream for real-time stream and system status updates.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>DELETE /streams/:id</code></td>",
    "<td>Terminate a specific stream by its numeric ID. Returns 200 on success, 404 if not found.</td>",
    "</tr>",
    "</table>",
    "</div>",
    "</div>",

    // Settings endpoints.
    "<div class=\"section\">",
    "<h3 id=\"api-settings\" tabindex=\"-1\">Settings</h3>",
    "<p>Server configuration and backup.</p>",
    "<div class=\"table-scroll\">",
    "<table>",
    ENDPOINT_TABLE_HEAD,
    "<tr>",
    "<td class=\"endpoint\"><code>POST /config</code></td>",
    "<td>Save configuration settings. Returns <code>{ success, message, willRestart, deferred, activeStreams, changes, pending }</code>: <code>changes</code> lists ",
    "the settings this save's reconcile applied live and applied to new streams, a retried value included, and the settings this save held for a restart or that ",
    "were refused; <code>pending</code> lists every saved setting the running server has not taken.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><a href=\"/config/export\"><code>GET /config/export</code></a></td>",
    "<td>Export current configuration as a JSON file download.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>POST /config/import</code></td>",
    "<td>Import configuration from JSON. Returns the same fields as POST /config. When running as a service, the server restarts only for settings marked " +
      escapeHtml(REACTIVITY_BADGES.restart.label) + ".</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>POST /config/restart-now</code></td>",
    "<td>Force immediate server restart regardless of active streams. Only works when running as a service.</td>",
    "</tr>",
    "</table>",
    "</div>",
    "</div>",

    // Diagnostics endpoints.
    "<div class=\"section\">",
    "<h3 id=\"api-diagnostics\" tabindex=\"-1\">Diagnostics</h3>",
    "<div class=\"table-scroll\">",
    "<table>",
    ENDPOINT_TABLE_HEAD,
    "<tr>",
    "<td class=\"endpoint\"><a href=\"/health\"><code>GET /health</code></a></td>",
    "<td>Health check returning JSON with browser status, memory usage, stream counts, and configuration.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><a href=\"/logs\"><code>GET /logs</code></a></td>",
    "<td>Recent log entries as JSON. Query params: <code>?lines=N</code> (default 100, max 1000), <code>?level=error|warn|info</code></td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>GET /logs/stream</code></td>",
    "<td>Server-Sent Events stream for real-time log entries. Query param: <code>?level=error|warn|info</code></td>",
    "</tr>",
    "</table>",
    "</div>",
    "</div>",

    // Example responses.
    "<div class=\"section\">",
    "<h3>Example: Health Check Response</h3>",
    "<pre>{",
    "  \"browser\": { \"captureImpaired\": false, \"connected\": true, \"pageCount\": 2 },",
    "  \"chrome\": \"Chrome/144.0.7559.110\",",
    "  \"clients\": { \"byType\": [{ \"count\": 1, \"type\": \"hls\" }], \"total\": 1 },",
    "  \"ffmpegAvailable\": true,",
    "  \"memory\": { \"heapTotal\": 120000000, \"heapUsed\": 85000000, \"rss\": 150000000, \"segmentBuffers\": 25000000 },",
    "  \"status\": \"healthy\",",
    "  \"streams\": { \"active\": 1, \"limit\": 10 },",
    "  \"timestamp\": \"2026-01-26T12:00:00.000Z\",",
    "  \"uptime\": 3600.5,",
    "  \"version\": \"1.0.12\"",
    "}</pre>",
    "</div>"
  ].join("\n");
}

/**
 * Generates the Channels tab content. This wraps the channel summary, the toolbar and the channels panel from routes/config/channels/table.ts, the Services
 * panel from routes/config/channels/servicesPanel.ts, the Custom Profiles panel and profile wizard modal from routes/config/services.ts, and includes the
 * profile-test dialog. The summary follows the tab's title, and the subtab bar heads a row that holds the Channels subtab's toolbar and Custom Profiles' beside
 * the tab list, outside its element, the stylesheet showing the summary and each toolbar on its own subtab alone.
 * @returns HTML content for the Channels tab.
 */
export function generateChannelsTabContent(): Markup {

  return joinMarkup([

    generateChannelSummary(),

    // Channels subtab bar. Uses scoped CSS classes to avoid collision with Settings tab subtabs. Each button renders unselected, because the root element
    // carries the selection, the stylesheet marks the selected button from it, and the subtab switcher sets aria-selected. A press and the bar's Left and Right
    // arrows reach the bar's switch through the action dispatcher.
    "<div class=\"channels-subtab-row\">",
    html("<div class=\"channels-subtab-bar\" role=\"tablist\" data-keydown-action=\"", ACTIONS.moveChannelsSubtab, "\">"),
    ...CHANNELS_SUBTABS.map((tab) => html("<button type=\"button\" class=\"channels-subtab-btn\" data-channels-subtab=\"", escapeHtml(tab.id),
      "\" role=\"tab\" aria-selected=\"false\" data-click-action=\"", ACTIONS.switchChannelsSubtab, "\">", escapeHtml(tab.label), "</button>")),
    "</div>",
    generateChannelToolbar(),
    generateProfileToolbar(),
    "</div>",

    // Channels subtab panel.
    "<div id=\"channels-subtab-channels\" class=\"channels-subtab-panel\">",
    "<div class=\"section\">",
    generateChannelsPanel(),
    "</div>",
    "</div>",

    // Services subtab panel. The section outlives each panel the server answers a write with, because the list control's listeners are delegated on it.
    "<div id=\"channels-subtab-services\" class=\"channels-subtab-panel\">",
    "<div class=\"section\">",
    generateServicesPanel(),
    "</div>",
    "</div>",

    // Custom Profiles subtab panel.
    "<div id=\"channels-subtab-custom-profiles\" class=\"channels-subtab-panel\">",
    "<div class=\"section\">",
    generateCustomProfilesPanel(),
    "</div>",
    "</div>",

    // Profile builder wizard modal.
    generateProfileWizardModal(),

    // Test flow dialog. Shown when the user starts a profile test to check selectors against a live page. Check Selectors stands under the sentence, with the
    // check's counts beneath it, and Done alone in the foot closes the test. It has no X, so it keeps Escape to itself.
    generateWizardModal({

      body: joinMarkup([
        html("<p id=\"test-modal-status\">A Chrome window has been opened on the PrismCast server. Navigate to the site and verify that your profile works.</p>"),
        html("<button type=\"button\" class=\"btn btn-tinted\" id=\"test-check-btn\" data-click-action=\"", ACTIONS.checkSelectors, "\">Check Selectors</button>"),
        html("<div id=\"test-selector-results\" hidden></div>") ], "\n"),
      buttons: [{ action: ACTIONS.endProfileTest, label: "Done", position: "right", variant: "primary" }],
      closable: false,
      id: "test-modal",
      title: "Profile Test"
    })
  ], "\n");
}

/**
 * Generates the Logs tab content: the level filter, the reload control, the log stream's state, and the area the page's log viewer draws the log in, which it
 * streams while the tab shows. The level filter is a radio group drawn as the segmented control, offering All and every level the logs route filters on, with All
 * chosen as the page is served, and each radio's change runs the one action that loads the history at the level chosen.
 * @returns HTML content for the Logs tab.
 */
export function generateLogsContent(): Markup {

  // All asks for no level, so its value is empty.
  const choices = [ { label: "All", level: "" }, ...LOG_LEVEL_FILTERS ];

  return joinMarkup([
    "<div class=\"log-controls\">",
    "<div class=\"log-level\">",
    "<span id=\"log-level-label\" class=\"log-level-label\">Level:</span>",
    "<div id=\"log-level\" class=\"log-level-choices\" role=\"radiogroup\" aria-labelledby=\"log-level-label\">",
    ...choices.map(({ label, level }) => html("<label class=\"log-level-choice\"><input type=\"radio\" class=\"log-level-radio\" name=\"log-level\" value=\"",
      escapeHtml(level), "\"", (level === "") ? " checked" : "", " data-change-action=\"", ACTIONS.logLevelChange, "\">", escapeHtml(label), "</label>")),
    "</div>",
    "</div>",
    html("<button class=\"btn btn-secondary\" data-click-action=\"", ACTIONS.reloadLogs, "\">Reload History</button>"),
    "<span id=\"sse-status\" class=\"log-stream-state\"></span>",
    "</div>",
    "<div id=\"log-container\" class=\"log-viewer\">",
    "<div class=\"log-connecting\">Connecting...</div>",
    "</div>"
  ], "\n");
}

/**
 * Generates the Settings tab content with subtabs for general, advanced, and backup.
 * @returns HTML content for the Settings tab.
 */
export function generateConfigContent(): Markup {

  /* The environment overrides and the pending view are each resolved once here and handed to every generator below in one context. The generators render a
   * disabled field and a badge for each setting the environment owns, and a marker for each saved setting the running process has not taken, so resolving
   * either per generator - or per advanced section, as the pass-through would do - would walk CONFIG_METADATA, process.env and the configuration gap once per
   * section for answers that cannot change inside one render.
   */
  const context = { envOverrides: getEnvOverrides(), pending: collectPendingSettings() };
  const lines: Markup[] = [];

  /* The subtab row: the subtab bar, settings tabs plus Backup, then beside the tab list and outside its element the one Reset to Defaults, which resets the
   * subtab that shows and steps aside on Backup, where it resets nothing, as the settings buttons do. Each subtab button renders unselected, because the root
   * element carries the selection, the stylesheet marks the selected button from it, and the subtab switcher sets aria-selected. A press and the bar's Left and
   * Right arrows reach the bar's switch through the action dispatcher.
   */
  lines.push(html("<div class=\"subtab-row\">"));
  lines.push(html("<div class=\"subtab-bar\" role=\"tablist\" data-keydown-action=\"", ACTIONS.moveConfigSubtab, "\">"));

  for(const tab of CONFIG_SUBTABS) {

    lines.push(html("<button type=\"button\" class=\"subtab-btn\" data-subtab=\"", escapeHtml(tab.id), "\" role=\"tab\" aria-selected=\"false\" data-click-action=\"",
      ACTIONS.switchConfigSubtab, "\">", escapeHtml(tab.label), "</button>"));
  }

  lines.push(html("</div>"));
  lines.push(html("<button type=\"button\" class=\"btn btn-secondary subtab-reset\" data-click-action=\"", ACTIONS.resetTabToDefaults, "\">Reset to Defaults</button>"));
  lines.push(html("</div>"));

  // Environment variable warning if applicable, under the subtab row on every subtab.
  if(context.envOverrides.size > 0) {

    lines.push(html("<div class=\"warning\">"));
    lines.push(html("<div class=\"warning-title\">Environment Variable Overrides</div>"));
    lines.push(html("Some settings are overridden by environment variables and cannot be changed through this interface. "));
    lines.push(html("To modify these settings, update your environment variables and restart the server."));
    lines.push(html("</div>"));
  }

  // Start the settings form (wraps the settings and advanced subtabs, not backup).
  lines.push(html("<form id=\"settings-form\" class=\"settings-form\" data-submit-action=\"", ACTIONS.submitSettingsForm, "\" data-submit-prevent-default>"));

  // General subtab panel with non-collapsible section headers.
  lines.push(html("<div id=\"subtab-settings\" class=\"subtab-panel\" role=\"tabpanel\">"));
  lines.push(generateSettingsTabContent(context));
  lines.push(html("</div>"));

  // Advanced subtab panel with collapsible sections.
  lines.push(html("<div id=\"subtab-advanced\" class=\"subtab-panel\" role=\"tabpanel\">"));
  lines.push(generateAdvancedTabContent(context));
  lines.push(html("</div>"));

  /* The settings buttons, the bar that floats at the window's foot over the form's subtabs: the count of settings that differ from what is saved and Discard
   * Changes, which the page shows while any does, then Reset All to Defaults and Save last. The bar stands inside the form, so Save submits it, and the
   * stylesheet hides it on the Backup subtab. The Save label is the same in every mode, because each field's badge carries when a save of it takes effect.
   */
  lines.push(html("<div id=\"settings-buttons\" class=\"save-bar\">"));
  lines.push(html("<span id=\"unsaved-count\" class=\"save-bar-count\" hidden></span>"));
  lines.push(html("<button type=\"button\" class=\"btn btn-quiet\" id=\"discard-btn\" data-click-action=\"", ACTIONS.discardSettingsChanges,
    "\" hidden>Discard Changes</button>"));
  lines.push(html("<button type=\"button\" class=\"btn btn-secondary\" data-click-action=\"", ACTIONS.resetAllToDefaults, "\">Reset All to Defaults</button>"));
  lines.push(html("<button type=\"submit\" class=\"btn btn-primary\" id=\"save-btn\">", escapeHtml(SAVE_SETTINGS_LABEL), "</button>"));
  lines.push(html("</div>"));

  lines.push(html("</form>"));

  // Backup subtab panel (outside form since it doesn't contain settings inputs).
  lines.push(html("<div id=\"subtab-backup\" class=\"subtab-panel\" role=\"tabpanel\">"));
  lines.push(generateBackupPanel());
  lines.push(html("</div>"));

  // Config path display.
  lines.push(generateSettingsFormFooter());

  return joinMarkup(lines, "\n");
}
