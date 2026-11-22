/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * content.ts: Tab content HTML generators for the PrismCast landing page.
 */
import { CHANNELS_SUBTABS, CONFIG_SUBTABS } from "./tabGroups.ts";
import { REACTIVITY_BADGES, RESTART_TIMING, SAVE_SETTINGS_LABEL } from "../config/vocabulary.ts";
import { collectPendingSettings, generateAdvancedTabContent, generateChannelsPanel, generateCustomProfilesPanel, generateProfileWizardModal,
  generateServicesPanel, generateSettingsFormFooter, generateSettingsTabContent } from "../config/index.ts";
import { ACTIONS } from "../clientActions.ts";
import { CONFIG } from "../../config/index.ts";
import type { LoginAlertView } from "./loginAlert.ts";
import { escapeHtml } from "../../utils/index.ts";
import { getEnvOverrides } from "../../config/userConfig.ts";
import { getProviderModuleInfo } from "../../browser/channelSelection.ts";

// A sentence naming several services lists them as English does, "A and B" or "A, B, and C", so every such note joins its names through this one formatter.
const SERVICE_LIST_FORMAT = new Intl.ListFormat("en", { type: "conjunction" });

// The link to the Services tab, which every sentence pointing a person there reads, so each points at one address under one name.
const SERVICES_TAB_LINK = "<a href=\"#channels/services\">Services tab</a>";

/**
 * Generates the active streams table for the Overview tab.
 * @returns HTML content for the active streams section.
 */
function generateActiveStreamsSection(): string {

  return [
    "<div id=\"streams-container\">",
    "<table id=\"streams-table\" class=\"streams-table\">",
    "<tbody id=\"streams-tbody\">",
    "<tr class=\"empty-row\"><td colspan=\"4\">No active streams</td></tr>",
    "</tbody>",
    "</table>",
    "</div>"
  ].join("\n");
}

/**
 * Generates the Backup subtab content with download and import functionality for both settings and channels.
 * @returns HTML content for the Backup subtab panel.
 */
function generateBackupPanel(): string {

  // The import note reads the same in every mode: an import applies each setting as a save would, so it names the settings that wait for a restart by the
  // restart badge's label and timing phrase, the words every other restart promise on the page composes from.
  const importNote = "Imported settings apply when the import completes, except those marked " + REACTIVITY_BADGES.restart.label + ", which take effect " +
    RESTART_TIMING + ".";

  return [

    // Panel description.
    "<p class=\"settings-panel-description\">Export and import configuration and channel data. See the ",
    "<a href=\"#help\">Backup and Migration</a> section in the Help tab for details on what is included, what is not, and how to migrate to ",
    "a new machine.</p>",

    // Settings backup section.
    "<div class=\"backup-group\">",
    "<div class=\"backup-group-title\">Settings Backup</div>",
    "<div class=\"backup-section\">",
    "<h3>Download Settings</h3>",
    "<p>Download your current server configuration as a JSON file. This includes all settings (server, browser, streaming, playback, etc.) ",
    "but does not include channel definitions.</p>",
    "<button type=\"button\" class=\"btn btn-export\" data-click-action=\"" + ACTIONS.exportConfig + "\">Download Settings</button>",
    "</div>",
    "<div class=\"backup-section\">",
    "<h3>Import Settings</h3>",
    "<p>Import a previously saved settings file. " + escapeHtml(importNote) + "</p>",
    "<button type=\"button\" class=\"btn btn-import\" data-click-action=\"" + ACTIONS.triggerSettingsImport + "\">Import Settings</button>",
    "<input type=\"file\" id=\"import-settings-file\" accept=\".json\" data-change-action=\"" + ACTIONS.importConfig + "\">",
    "</div>",
    "</div>",

    // Channels backup section.
    "<div class=\"backup-group\">",
    "<div class=\"backup-group-title\">Channels Backup</div>",
    "<div class=\"backup-section\">",
    "<h3>Download Channels</h3>",
    "<p>Download your channel definitions as a JSON file. This includes the channels you added, your changes to predefined channels, and each channel's source order, ",
    "switches and anchors.</p>",
    "<button type=\"button\" class=\"btn btn-export\" data-click-action=\"" + ACTIONS.exportChannels + "\">Download Channels</button>",
    "</div>",
    "<div class=\"backup-section\">",
    "<h3>Import Channels</h3>",
    "<p>Import channel definitions from a previously saved file. This will <strong>replace all existing user channels</strong>, and their source orders when the file ",
    "holds them.</p>",
    "<button type=\"button\" class=\"btn btn-import\" data-click-action=\"" + ACTIONS.triggerChannelsImport + "\">Import Channels</button>",
    "<input type=\"file\" id=\"import-channels-file\" accept=\".json\" data-change-action=\"" + ACTIONS.importChannels + "\">",
    "</div>",
    "</div>"
  ].join("\n");
}

/**
 * Generates the Overview tab content with a comprehensive user guide covering what PrismCast is, video quality expectations, quick start instructions,
 * Plex integration, tuning speed, channel authentication, working with channels, and system requirements.
 * @param baseUrl - The base URL for the server.
 * @param loginAlert - The login alert's view, whose lines open the tab.
 * @returns HTML content for the Overview tab.
 */
export function generateOverviewContent(baseUrl: string, loginAlert: LoginAlertView): string {

  const providerInfo = getProviderModuleInfo();
  const slowProviderLabels = providerInfo.filter((p) => p.noDirectTuneOptimization).map((p) => escapeHtml(p.label)).sort();

  return [

    // The login alert's lines first, one warning per service the alert names, above the active streams. The status script rewrites them as the view changes.
    "<div id=\"login-alert-lines\">" + loginAlert.lines + "</div>",

    // Active streams table.
    generateActiveStreamsSection(),

    // What is PrismCast.
    "<div class=\"section\">",
    "<h3>What Is PrismCast?</h3>",
    "<p>PrismCast captures live video from web-based TV players by driving a real Chrome browser. It navigates to streaming sites, captures the ",
    "screen and audio output, and serves the result as HLS streams over HTTP. For TV Everywhere sites that deliver non-DRMed streams, PrismCast can also ",
    "bypass screen capture entirely and consume the stream directly at full service quality with significantly lower CPU usage. Think of it as a ",
    "<strong>virtual TV tuner for web-based content</strong> &mdash; it lets Channels DVR (and other applications) record and watch content from ",
    "streaming sites that do not offer direct video URLs.</p>",
    "<p>PrismCast is built around three priorities, in order:</p>",
    "<ol>",
    "<li><strong>Reliability</strong> &mdash; tuning a channel always delivers that channel. When the primary approach fails, fallback strategies ",
    "ensure the tune still succeeds.</li>",
    "<li><strong>Health monitoring</strong> &mdash; once a channel is playing, PrismCast continuously monitors the stream and takes corrective ",
    "action automatically if issues arise.</li>",
    "<li><strong>Speed</strong> &mdash; tuning and recovery should be as fast as possible, but never at the expense of reliability.</li>",
    "</ol>",
    "<p>The ordering is intentional. PrismCast will always choose the reliable path over the fast one.</p>",
    "</div>",

    // Video Quality.
    "<div class=\"section\">",
    "<h3>Video Quality</h3>",
    "<p><strong>PrismCast delivers H.264 or HEVC video with AAC stereo audio</strong> at configurable quality presets ranging from 480p to 4K. ",
    "Quality presets can be changed in the <a href=\"#config/settings\">Configuration</a> tab.</p>",
    "<p>For screen-captured channels, this is <em>not</em> a replacement for native 4K, HDR, Dolby Vision, or surround sound &mdash; PrismCast ",
    "captures directly from Chrome's media pipeline with <strong>no video transcoding</strong>, which is why tuning is fast and CPU usage stays low. ",
    "A capture matches the resolution its channel delivers, up to the preset. ",
    "A small display does not cap it; the Chrome window stays minimized while a screen capture runs, and ",
    "PrismCast leaves it wherever you put it and on whatever tab you had. Restoring the window and clicking a capture tab records that window's clipped view of ",
    "the stream for about a second, until PrismCast re-issues the capture surface. ",
    "For channels using <strong>native HLS streaming</strong> (TV Everywhere sites with non-DRMed streams), PrismCast delivers the service's original ",
    "stream quality without screen capture limitations. The result is good quality video that works well for everyday viewing and DVR recording. ",
    "PrismCast is designed for content you <strong>cannot get any other way</strong> in Channels DVR: network streaming sites, free ad-supported TV, ",
    "and live channels that only exist on the web.</p>",
    "</div>",

    // Quick Start (Channels DVR).
    "<div class=\"section\">",
    "<h3>Quick Start</h3>",
    "<p>To add PrismCast channels to Channels DVR:</p>",
    "<ol>",
    "<li>Go to <strong>Settings &rarr; Custom Channels</strong> in your Channels DVR server.</li>",
    "<li>Click <strong>Add Source</strong> and select <strong>M3U Playlist</strong>.</li>",
    "<li>Enter the playlist URL: <code id=\"overview-playlist-url\">" + baseUrl + "/playlist</code> ",
    "<button class=\"btn-copy-inline\" data-click-action=\"" + ACTIONS.copyOverviewPlaylistUrl + "\" title=\"Copy URL\">Copy</button></li>",
    "<li>Set <strong>Stream Format</strong> to <strong>HLS</strong>.</li>",
    "<li>Optionally, go to the " + SERVICES_TAB_LINK + " of the <a href=\"#channels\">Channels tab</a> and rank the streaming services you ",
    "subscribe to. This controls which channels Channels DVR sees in the playlist.</li>",
    "<li>Your configured channels will be imported automatically.</li>",
    "</ol>",
    "<p>Individual channels can also be streamed directly using HLS URLs like <code>" + baseUrl + "/hls/nbc/stream.m3u8</code>.</p>",
    "</div>",

    // Plex Integration.
    "<div class=\"section\">",
    "<h3>Plex Integration</h3>",
    "<p>PrismCast includes builtin HDHomeRun emulation, allowing Plex to use it as a network tuner for live TV and DVR recording.</p>",
    "<ol>",
    "<li>In Plex, go to <strong>Settings &rarr; Live TV &amp; DVR &rarr; Set Up Plex DVR</strong>.</li>",
    "<li>Enter your PrismCast server address with port " + String(CONFIG.hdhr.port) + " (e.g., <code>192.168.1.100:" + String(CONFIG.hdhr.port) + "</code>).</li>",
    "<li>Plex will detect PrismCast as an HDHomeRun tuner and import available channels.</li>",
    "</ol>",
    "<p>HDHomeRun emulation can be configured in the <a href=\"#config/settings\">HDHomeRun / Plex</a> configuration tab.</p>",
    "</div>",

    // Tuning Speed.
    "<div class=\"section\">",
    "<h3>Tuning Speed</h3>",
    "<p>When a client requests a channel, PrismCast navigates Chrome to the streaming site, locates the video player, starts capture, and serves the ",
    "first HLS segment. How long this takes depends on the channel type:</p>",

    "<h4>Direct URL Channels (~3&ndash;5 seconds)</h4>",
    "<p>Sites where PrismCast navigates directly to a player page and video starts automatically. ",
    "Examples: NBC, ABC, Paramount+, USA Network.</p>",

    "<h4>Guide-Based Services &mdash; First Tune (~5&ndash;10 seconds)</h4>",
    "<p>Sites where PrismCast navigates a live TV guide to find and select the channel. The first tune for a given channel can be slower because the ",
    "guide grid may have to be searched. Examples: " + providerInfo.map((p) => escapeHtml(p.label)).sort().join(", ") + ".</p>",
    ...(slowProviderLabels.length > 0 ? [
      "<p class=\"description-hint\">Note: " + SERVICE_LIST_FORMAT.format(slowProviderLabels) +
      " players are slow to initialize &mdash; expect 15&ndash;30 seconds for channel changes. " +
      "This is a limitation of the web player, not PrismCast.</p>"] : []),

    "<h4>Guide-Based Services &mdash; Subsequent Tunes (~3&ndash;5 seconds)</h4>",
    "<p>After the first tune, PrismCast caches channel data for <strong>" +
    providerInfo.filter((p) => !p.noDirectTuneOptimization).map((p) => escapeHtml(p.label)).sort().join(", ") +
    "</strong>. Subsequent tunes skip guide navigation entirely and are comparable to direct URL channels. " +
    "If cached data becomes stale, PrismCast falls back to guide navigation transparently." +
    (slowProviderLabels.length > 0 ? " " + SERVICE_LIST_FORMAT.format(slowProviderLabels) +
    " do not benefit from this optimization &mdash; each tune requires a full page load of the player." : "") + "</p>",

    "<h4>Idle Window</h4>",
    "<p>Streams stay alive for <strong>30 seconds</strong> after the last client disconnects (configurable in the ",
    "<a href=\"#config/settings\">Configuration</a> tab). This means channel surfing in Channels DVR is instant for recently-viewed channels &mdash; ",
    "no re-tuning is needed. Combined with channel caching, the system gets faster the more you use it.</p>",
    "</div>",

    // Channel Login.
    "<div class=\"section\">",
    "<h3>Channel Login</h3>",
    "<p>When a service needs you to log in, PrismCast shows an alert at the top of every page and above the Overview's streams. ",
    "Click its Log in button to open that service in PrismCast's Chrome window.</p>",
    "<p>PrismCast can also log a service back in on its own, with the password Chrome saved for it. This automatic login is off for every service until you ",
    "turn on the service's <strong>Automatic login</strong> switch on the " + SERVICES_TAB_LINK + ", and it is offered for ",
    "HBO Max, Cox, DirecTV, Disney+, Hulu, Paramount+, Sling TV and Xfinity. The note beside each switch sums up what PrismCast does for that service. ",
    "When the login of a service whose automatic login is on lapses, ",
    "PrismCast makes one attempt in the background, tries again later when the service's login page was too slow to load, and otherwise makes no other ",
    "until a login is confirmed, and an attempt it cannot finish leaves the alert asking you to log in. ",
    "When a service's login form has a box for agreeing to its terms, automatic login ticks that box the way you do when you sign in, ",
    "and leaves every other box on the form alone. ",
    "When HBO Max asks you to agree to its terms before you sign in, automatic login agrees the way you do. ",
    "On Xfinity, automatic login also ticks Keep me signed in. ",
    "Saved logins live in PrismCast's Chrome profile folder under Chrome's basic protection, so a backup or copy of that folder, a Docker volume ",
    "included, carries them. While automatic login is on for Disney+, Hulu, DirecTV or Xfinity, any script on a page of a site whose login Chrome ",
    "saved, third-party scripts included, can ask Chrome for that login without a prompt. That exposure comes with their automatic login, because ",
    "Chrome does not fill their login pages on its own. Turning automatic login on for one of them takes effect ",
    "at once when the running Chrome started with any of them on, and otherwise at Chrome's next quiet restart, ",
    "which PrismCast runs once nothing has streamed for five minutes. Turning it off stops its attempts at once, while scripts keep their ",
    "prompt-free answers until the quiet restart after it is off for all of them.</p>",
    "<p>Automatic login needs Google Chrome 126 or later. It uses a login Chrome saved in PrismCast's own window, so log in there once and accept Chrome's ",
    "offer to save the password. An attempt starts after PrismCast finds a service logged out, so the tune on that service that found it logged out still fails, ",
    "and turning automatic login on for a service the alert already names takes effect the next time PrismCast finds that service logged out.</p>",
    "<p>Automatic login never answers a step only a person can: it stops, and the alert asks you to log in, when the login page asks for an emailed code, ",
    "shows a human check or asks for anything else a saved login cannot fill, or when Chrome has no saved login to fill its login fields or the page ",
    "still asks for the password after the saved one goes in. Sling TV's login page may show a human check, which stops automatic login. ",
    "To clear a stop, click the alert's <strong>Log in</strong> button, finish logging in, accepting Chrome's offer to save or update the password, ",
    "and click <strong>Done</strong>. Once PrismCast's check confirms the login, automatic login runs again the next time the login lapses.</p>",
    "<p>PrismCast can also sign you in to a channel website you watch through your TV provider, such as CNN.com or Food Network, whenever the site asks ",
    "you to sign in with your TV provider, whether for the first time or after its link lapses. This is off until you turn on the ",
    "<strong>Automatic TV Everywhere login</strong> switch on Channel Website's row of the " + SERVICES_TAB_LINK + ", and one switch ",
    "covers every channel website. About once a day, while nothing is playing, PrismCast checks the channel websites it has signed you in to and signs you ",
    "in again where a site has dropped its link. Some sites cannot be checked this way, and on those PrismCast notices only when a tune finds the site asking, ",
    "so that tune falls back to another of the channel's sources, or fails when it has none to try, and PrismCast then tries to sign you in for the next tune. ",
    "To sign you in, PrismCast makes one attempt in the background: it clicks the site's TV provider button and chooses one of your services from the site's ",
    "list, trying the services you are logged in to in the order of Your Services. It sends no password, and the only thing it ever types is your TV provider's name ",
    "into a site's provider search box. When a site shows a terms prompt over its TV provider button or over your service in its list, PrismCast agrees to it the ",
    "way you do when you link the site yourself. PrismCast declines a cookie banner it recognizes, as it does when it tunes, and stops at anything else that is in ",
    "the way. If the site sends PrismCast to a service's own login page, PrismCast checks that service's login and tries your next service, and it stops wherever the ",
    "site's own page asks for a password or email. On Google's pages, when you link through YouTube TV, PrismCast chooses your Google account when Google shows only ",
    "one, and continues past Google's request to share it with the site, the way you do when you link the site yourself. PrismCast remembers which service ",
    "linked each site whose link it can confirm, and tries it first the next time. It makes no other attempt on that site until it confirms the site is ",
    "linked or you log in to the site yourself, and an attempt it cannot finish leaves the alert asking you to log in, where the site's row keeps its ",
    "<strong>Dismiss</strong>. PrismCast signs you in to Fox One the same way once its own <strong>Automatic TV Everywhere login</strong> switch is on.</p>",
    "<p>Many streaming channels require a TV provider login before content can be accessed. To log in:</p>",
    "<ol>",
    "<li>Go to the <a href=\"#channels\">Channels tab</a>.</li>",
    "<li>Click the <strong>login icon</strong> next to the channel, then <strong>Log in</strong> beside the source you want.</li>",
    "<li>A browser window will open with that source's page.</li>",
    "<li>Finish logging in to your TV provider in the browser.</li>",
    "<li>Click <strong>Done</strong> when your login is complete.</li>",
    "</ol>",
    "<p>While the login box is open, PrismCast starts no new streams, recordings included, until you click <strong>Done</strong>, and the login closes ",
    "on its own after 15 minutes. After you click Done, PrismCast checks the service's login with a fresh read of its guide or its page and shows the result. ",
    "If you do not want to log in to a service the alert names, click its <strong>Dismiss</strong>. When automatic login stops at a step it cannot complete, ",
    "the alert says why, and a service's row offers <strong>Log in</strong> alone until a login is confirmed, while a channel website's row keeps its ",
    "<strong>Dismiss</strong>. A line that automatic login could handle while its switch is off links to that switch on the Services tab.</p>",
    "<p>You can also log in by service: open <strong>Manage Channels &rarr; Service Setup</strong> on the <a href=\"#channels\">Channels tab</a>, ",
    "pick your services, and click <strong>Log in</strong> for each.</p>",
    "<p>Your login credentials are saved in the browser profile and persist across restarts. You only need to log in once per TV provider. ",
    "The <a href=\"#channels\">Channels tab</a> shows <strong>green and red indicators</strong> next to each channel reflecting the last tune result, ",
    "and <strong>login badges</strong> that confirm which services have active sessions. Some TV providers periodically expire ",
    "sessions on their end, requiring you to log in again. This is a service limitation, not a PrismCast issue &mdash; log in again from the login alert ",
    "or the channel's login icon.</p>",
    "<p class=\"description-hint\">If PrismCast is running headless or on a remote server, use a VNC client to access the browser to log in.</p>",
    "</div>",

    // Working with Channels.
    "<div class=\"section\">",
    "<h3>Working with Channels</h3>",

    "<h4>Predefined Channels</h4>",
    "<p>PrismCast ships with channels across multiple streaming services, maintained and updated with each release. You can disable any channels ",
    "you do not need from the <a href=\"#channels\">Channels tab</a>. The predefined set covers common networks and is a good starting point &mdash; ",
    "enable what you watch and disable the rest. You can also override any predefined channel with your own custom definition ",
    "(see <em>Overriding Predefined Channels</em> below).</p>",

    "<h4>Channel Sources</h4>",
    "<p>Some channels (Comedy Central, Fox, NBC, etc.) are available from several sources. Click a channel's <strong>Sources</strong> in the table to give it an order ",
    "of its own, switch a source off, or add a custom source. Otherwise it follows <strong>Your Services</strong>.</p>",

    "<h4>Your Services</h4>",
    "<p>Rank the services you subscribe to on the " + SERVICES_TAB_LINK + ". A channel appears in the playlist that Channels DVR imports when one ",
    "of its sources is on your list, so set this before adding the playlist source in the <a href=\"#overview\">Quick Start</a>. With no list saved, each channel tunes ",
    "from its usual source and does not fall back. You can also narrow a playlist with the <code>?service=</code> query parameter on its URL.</p>",

    "<h4>User-Defined Channels</h4>",
    "<p>You can add custom channels for any streaming site. Provide a URL, select a site profile, and PrismCast will capture it. For sites with ",
    "multiple live channels (like a live TV service), the <strong>Channel Selector</strong> field tells PrismCast which channel to tune to &mdash; ",
    "the expected value depends on the service. When adding or editing a channel, select a profile to see the <strong>Profile Reference</strong> ",
    "section with site-specific guidance, including expected channel selector formats for known services.</p>",

    "<h4>User-Defined Service Profiles</h4>",
    "<p>You can add support for streaming sites that PrismCast does not have builtin support for. The <a href=\"#channels/custom-profiles\">Custom Profiles tab</a> ",
    "includes a step-by-step wizard that guides you through creating a custom site profile &mdash; defining how to find the video, handle iframes, ",
    "and interact with the player. You can also export your profiles as <strong>service packs</strong> to share with other PrismCast users, and ",
    "import packs that others have created.</p>",

    "<h4>Overriding Predefined Channels</h4>",
    "<p>To override a predefined channel, create a user-defined channel with the same channel key. Both versions appear among the channel's ",
    "<strong>Sources</strong> &mdash; yours labeled <em>Custom</em> and the original with its service name. You can reorder them at any time.</p>",
    "<p class=\"description-hint\">For automation and integration with other workflows, see the <a href=\"#api\">API Reference</a> tab for the full HTTP API.</p>",
    "</div>",

    // Requirements.
    "<div class=\"section\">",
    "<h3>Requirements</h3>",
    "<ul>",
    "<li>Google Chrome browser installed.</li>",
    "<li>Sufficient memory for browser automation (2GB+ recommended).</li>",
    "<li>Network access to streaming sites.</li>",
    "</ul>",
    "<p class=\"description-hint\">See the <a href=\"#help\">Help</a> tab for platform-specific requirements and troubleshooting.</p>",
    "</div>"
  ].join("\n");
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
 * Generates the API Reference tab content with endpoint documentation.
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
    "<h3 id=\"api-streaming\">Streaming</h3>",
    "<div class=\"table-scroll\">",
    "<table>",
    "<tr><th style=\"width: 35%;\">Endpoint</th><th>Description</th></tr>",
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
    "<h3 id=\"api-playlist\">Playlist</h3>",
    "<div class=\"table-scroll\">",
    "<table>",
    "<tr><th style=\"width: 35%;\">Endpoint</th><th>Description</th></tr>",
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
    "<h3 id=\"api-channels\">Channels</h3>",
    "<p>Channel definitions, import/export, and predefined channel management.</p>",
    "<div class=\"table-scroll\">",
    "<table>",
    "<tr><th style=\"width: 35%;\">Endpoint</th><th>Description</th></tr>",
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
    "<h3 id=\"api-services\">Services</h3>",
    "<p>Channel discovery, the service list, and channel source orders.</p>",
    "<div class=\"table-scroll\">",
    "<table>",
    "<tr><th style=\"width: 35%;\">Endpoint</th><th>Description</th></tr>",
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
    "<td>Clear every channel's own order, switches and anchors, so each follows the service list. Returns what it cleared in <code>previous</code>, for " +
    "<code>POST /config/channels/restore-sources</code>.</td>",
    "</tr>",
    "<tr>",
    "<td class=\"endpoint\"><code>POST /config/channels/restore-sources</code></td>",
    "<td>Restore channel orders, switches and anchors. Body: <code>{ \"channelSources\": { \"nbc\": { \"anchors\": { \"nbc\": true }, \"first\": [\"nbc-hulu\"] } } }" +
    "</code>, each channel's entry merging over its current one.</td>",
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
    "<h3 id=\"api-profiles\">Profiles</h3>",
    "<p>Custom site profiles and service pack distribution. Profiles define how PrismCast interacts with a streaming site. " +
    "Service packs bundle profiles, domain mappings, and optional channels for sharing across instances.</p>",
    "<div class=\"table-scroll\">",
    "<table>",
    "<tr><th style=\"width: 35%;\">Endpoint</th><th>Description</th></tr>",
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
    "<td>Delete a user-defined profile and its associated domain mappings.</td>",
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
    "<h3 id=\"api-auth\">Login</h3>",
    "<div class=\"table-scroll\">",
    "<table>",
    "<tr><th style=\"width: 35%;\">Endpoint</th><th>Description</th></tr>",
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
    "<h3 id=\"api-management\">Management</h3>",
    "<div class=\"table-scroll\">",
    "<table>",
    "<tr><th style=\"width: 35%;\">Endpoint</th><th>Description</th></tr>",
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
    "<h3 id=\"api-settings\">Settings</h3>",
    "<p>Server configuration and backup.</p>",
    "<div class=\"table-scroll\">",
    "<table>",
    "<tr><th style=\"width: 35%;\">Endpoint</th><th>Description</th></tr>",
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
    "<h3 id=\"api-diagnostics\">Diagnostics</h3>",
    "<div class=\"table-scroll\">",
    "<table>",
    "<tr><th style=\"width: 35%;\">Endpoint</th><th>Description</th></tr>",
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
 * Generates the Channels tab content. This wraps the channels panel from routes/config/channels/table.ts, the Services panel from
 * routes/config/channels/servicesPanel.ts, the Custom Profiles panel and profile wizard modal from routes/config/services.ts, and includes the profile-test dialog.
 * @returns HTML content for the Channels tab.
 */
export function generateChannelsTabContent(): string {

  return [

    // Channels subtab bar. Uses scoped CSS classes to avoid collision with Configuration tab subtabs. Each button renders unselected, because the root element
    // carries the selection, the stylesheet marks the selected button from it, and the subtab switcher sets aria-selected.
    "<div class=\"channels-subtab-bar\" role=\"tablist\">",
    ...CHANNELS_SUBTABS.map((tab) => "<button type=\"button\" class=\"channels-subtab-btn\" data-channels-subtab=\"" + tab.id +
      "\" role=\"tab\" aria-selected=\"false\">" + tab.label + "</button>"),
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

    // Test flow dialog. Shown when the user starts a profile test to check selectors against a live page.
    "<div id=\"test-modal\" class=\"login-modal\" style=\"display: none;\" role=\"dialog\" aria-modal=\"true\" aria-labelledby=\"test-modal-title\">",
    "<div class=\"login-modal-content\">",
    "<h3 id=\"test-modal-title\">Profile Test</h3>",
    "<p id=\"test-modal-status\">A Chrome window has been opened on the PrismCast server. Navigate to the site and verify that your profile works.</p>",
    "<div id=\"test-selector-results\" style=\"display: none;\"></div>",
    "<div class=\"login-modal-buttons\" style=\"gap: 8px;\">",
    "<button type=\"button\" class=\"btn btn-secondary\" id=\"test-check-btn\" data-click-action=\"" + ACTIONS.checkSelectors + "\">Check Selectors</button>",
    "<button type=\"button\" class=\"btn btn-primary\" data-click-action=\"" + ACTIONS.endProfileTest + "\">Done</button>",
    "</div>",
    "</div>",
    "</div>"
  ].join("\n");
}

/**
 * Generates the Logs tab content with the log viewer controls and display area. Uses Server-Sent Events for real-time log streaming instead of polling.
 * @returns HTML content for the Logs tab.
 */
export function generateLogsContent(): string {

  return [
    "<div class=\"section\">",
    "<div class=\"log-controls\" style=\"display: flex; gap: 15px; align-items: center; margin-bottom: 15px; flex-wrap: wrap;\">",
    "<div>",
    "<label for=\"log-level\" style=\"margin-right: 5px;\">Level:</label>",
    "<select id=\"log-level\" data-change-action=\"" + ACTIONS.logLevelChange + "\">",
    "<option value=\"\">All</option>",
    "<option value=\"error\">Errors</option>",
    "<option value=\"warn\">Warnings</option>",
    "<option value=\"info\">Info</option>",
    "</select>",
    "</div>",
    "<button class=\"btn btn-primary btn-sm\" data-click-action=\"" + ACTIONS.reloadLogs + "\">Reload History</button>",
    "<span id=\"sse-status\" style=\"font-size: 13px; margin-left: auto;\"></span>",
    "</div>",
    "</div>",
    "<div id=\"log-container\" class=\"log-viewer\">",
    "<div class=\"log-connecting\">Connecting...</div>",
    "</div>",

    // Log viewer JavaScript with SSE support.
    "<script>",
    "var logContainer = document.getElementById('log-container');",
    "var sseStatus = document.getElementById('sse-status');",
    "var eventSource = null;",
    "var isConsoleMode = false;",
    "var currentLevel = '';",

    // Load historical logs from the /logs endpoint.
    "async function loadLogs() {",
    "  var level = document.getElementById('log-level').value;",
    "  var url = '/logs?lines=500';",
    "  if(level) { url += '&level=' + level; }",
    "  try {",
    "    var res = await fetch(url);",
    "    var data = await res.json();",
    "    if(data.mode === 'console') {",
    "      isConsoleMode = true;",
    "      logContainer.innerHTML = '<div class=\"log-warn\">File logging is disabled. Logs are being written to the console.</div>';",
    "      return;",
    "    }",
    "    isConsoleMode = false;",
    "    if(data.entries.length === 0) {",
    "      logContainer.innerHTML = '<div class=\"log-muted\">No log entries found.</div>';",
    "    } else {",
    "      renderHistoricalLogs(data.entries);",
    "    }",
    "  } catch(err) {",
    "    logContainer.innerHTML = '<div class=\"log-error\">Error loading logs: ' + escapeHtml(err.message || '') + '</div>';",
    "  }",
    "}",

    // Render historical log entries (replaces container content).
    "function renderHistoricalLogs(entries) {",
    "  var html = '';",
    "  for (var i = 0; i < entries.length; i++) {",
    "    html += formatLogEntry(entries[i]);",
    "  }",
    "  logContainer.innerHTML = html;",
    "  logContainer.scrollTop = logContainer.scrollHeight;",
    "}",

    // Format a single log entry as HTML using CSS classes for theme-aware colors.
    "function formatLogEntry(entry) {",
    "  var cls = 'log-entry';",
    "  if(entry.level === 'error') { cls += ' log-error'; }",
    "  else if(entry.level === 'warn') { cls += ' log-warn'; }",
    "  else if(entry.level === 'debug') { cls += ' log-debug'; }",
    "  var levelBadge = '';",
    "  if(entry.level !== 'info') {",
    "    var tag = entry.categoryTag ? entry.level.toUpperCase() + ':' + entry.categoryTag : entry.level.toUpperCase();",
    "    levelBadge = '[' + escapeHtml(tag) + '] ';",
    "  }",
    "  return '<div class=\"' + cls + '\">[' + escapeHtml(entry.timestamp) + '] ' + levelBadge + escapeHtml(entry.message) + '</div>';",
    "}",

    // Append a single log entry (for SSE streaming).
    "function appendLogEntry(entry) {",
    "  if (isConsoleMode) { return; }",
    "  var level = document.getElementById('log-level').value;",
    "  if (level && (entry.level !== level)) { return; }",
    "  var wasAtBottom = (logContainer.scrollHeight - logContainer.scrollTop - logContainer.clientHeight) < 50;",
    "  var entryHtml = formatLogEntry(entry);",
    "  logContainer.insertAdjacentHTML('beforeend', entryHtml);",
    "  if (wasAtBottom) { logContainer.scrollTop = logContainer.scrollHeight; }",
    "}",

    // The escapeHtml that formatLogEntry calls is the shared client-escape SSOT installed on window by the shared utilities script, which the page emits before this
    // log-viewer script; there is no local copy here.

    // Track the last time any SSE event was received from the logs stream. Used by the staleness checker below.
    "var lastLogsEventTime = 0;",
    "var logsStalenessInterval = null;",

    // Connect to the SSE stream.
    "function connectSSE() {",
    "  if(eventSource) { eventSource.close(); }",
    "  if(logsStalenessInterval) { clearInterval(logsStalenessInterval); }",
    "  eventSource = new EventSource('/logs/stream');",
    "  lastLogsEventTime = Date.now();",
    "  sseStatus.innerHTML = '<span class=\"status-dot\" style=\"color: var(--stream-buffering);\">&#9679;</span> Connecting...';",

    // Same on() wrapper pattern as the status stream. Updates the staleness timestamp on every data event so the 45-second checker stays
    // satisfied as long as any data (heartbeats or log entries) is flowing. Lifecycle handlers (onopen, onerror) stay outside the wrapper.
    "  function on(event, handler) {",
    "    eventSource.addEventListener(event, function(e) {",
    "      lastLogsEventTime = Date.now();",
    "      if(handler) { handler(e); }",
    "    });",
    "  }",
    "  on('heartbeat');",
    "  on('message', function(e) {",
    "    try {",
    "      var entry = JSON.parse(e.data);",
    "      appendLogEntry(entry);",
    "    } catch(err) { /* Ignore parse errors. */ }",
    "  });",
    "  eventSource.onopen = function() {",
    "    lastLogsEventTime = Date.now();",
    "    sseStatus.innerHTML = '<span class=\"status-dot\" style=\"color: var(--stream-healthy);\">&#9679;</span> Live';",
    "    loadLogs();",
    "  };",
    "  eventSource.onerror = function() {",
    "    sseStatus.innerHTML = '<span class=\"status-dot\" style=\"color: var(--stream-error);\">&#9679;</span> Disconnected';",
    "  };",

    // The 45-second window is 1.5 times the server's 30-second heartbeat (HEARTBEAT_INTERVAL_MS in routes/sse.ts), so a heartbeat that arrives late still lands
    // inside it and a quiet log stream does not reconnect. Slowing the heartbeat past this window makes every quiet stream reconnect forever, so the two values
    // change together. The check itself runs every 45 seconds, so a dead stream is detected within about 90 seconds.
    "  logsStalenessInterval = setInterval(function() {",
    "    if((Date.now() - lastLogsEventTime) > 45000) { connectSSE(); }",
    "  }, 45000);",
    "}",

    // Disconnect from the SSE stream.
    "function disconnectSSE() {",
    "  if(logsStalenessInterval) { clearInterval(logsStalenessInterval); logsStalenessInterval = null; }",
    "  if (eventSource) {",
    "    eventSource.close();",
    "    eventSource = null;",
    "  }",
    "  sseStatus.innerHTML = '';",
    "}",

    // Handle level filter change (reload history with new filter, SSE filters client-side).
    "function onLevelChange() {",
    "  loadLogs();",
    "}",

    // Resize the log viewer to fill the remaining viewport height below its top edge, with a small bottom margin for breathing room.
    "function resizeLogViewer() {",
    "  var top = logContainer.getBoundingClientRect().top;",
    "  var newHeight = window.innerHeight - top - 40;",
    "  if(newHeight > 200) { logContainer.style.height = newHeight + 'px'; }",
    "}",
    "window.addEventListener('resize', resizeLogViewer);",

    // Handle tab activation events for logs SSE connection. The onopen handler calls loadLogs() to ensure history is loaded on both initial
    // connection and reconnection after a disconnect.
    "document.addEventListener('tabactivated', function(e) {",
    "  if (e.detail.category === 'logs') {",
    "    connectSSE();",
    "    resizeLogViewer();",
    "  } else {",
    "    disconnectSSE();",
    "  }",
    "});",

    // Action registrations. The Reload History button and the level-filter select both dispatch via the project-wide action dispatcher.
    "window.registerAction('" + ACTIONS.logLevelChange + "', () => onLevelChange());",
    "window.registerAction('" + ACTIONS.reloadLogs + "', () => loadLogs());",

    "</script>"
  ].join("\n");
}

/**
 * Generates the Configuration tab content with subtabs for settings, advanced, and backup.
 * @returns HTML content for the Configuration tab.
 */
export function generateConfigContent(): string {

  /* The environment overrides and the pending view are each resolved once here and handed to every generator below in one context. The generators render a
   * disabled field and a badge for each setting the environment owns, and a marker for each saved setting the running process has not taken, so resolving
   * either per generator - or per advanced section, as the pass-through would do - would walk CONFIG_METADATA, process.env and the configuration gap once per
   * section for answers that cannot change inside one render.
   */
  const context = { envOverrides: getEnvOverrides(), pending: collectPendingSettings() };
  const lines: string[] = [];

  // Environment variable warning if applicable.
  if(context.envOverrides.size > 0) {

    lines.push("<div class=\"warning\">");
    lines.push("<div class=\"warning-title\">Environment Variable Overrides</div>");
    lines.push("Some settings are overridden by environment variables and cannot be changed through this interface. ");
    lines.push("To modify these settings, update your environment variables and restart the server.");
    lines.push("</div>");
  }

  // Subtab bar: Settings tabs plus Backup. Each button renders unselected, because the root element carries the selection, the stylesheet marks the selected
  // button from it, and the subtab switcher sets aria-selected.
  lines.push("<div class=\"subtab-bar\" role=\"tablist\">");

  for(const tab of CONFIG_SUBTABS) {

    lines.push("<button type=\"button\" class=\"subtab-btn\" data-subtab=\"" + escapeHtml(tab.id) + "\" role=\"tab\" aria-selected=\"false\">" +
      escapeHtml(tab.label) + "</button>");
  }

  lines.push("</div>");

  // Start the settings form (wraps the settings and advanced subtabs, not backup).
  lines.push("<form id=\"settings-form\" data-submit-action=\"" + ACTIONS.submitSettingsForm + "\" data-submit-prevent-default>");

  // Settings subtab panel with non-collapsible section headers.
  lines.push("<div id=\"subtab-settings\" class=\"subtab-panel\" role=\"tabpanel\">");
  lines.push(generateSettingsTabContent(context));
  lines.push("</div>");

  // Advanced subtab panel with collapsible sections.
  lines.push("<div id=\"subtab-advanced\" class=\"subtab-panel\" role=\"tabpanel\">");
  lines.push(generateAdvancedTabContent(context));
  lines.push("</div>");

  // Settings buttons, which the stylesheet hides on the Backup subtab. The Save label is the same in every mode, because each field's badge carries when a save
  // of it takes effect.
  lines.push("<div id=\"settings-buttons\" class=\"button-row\">");
  lines.push("<button type=\"submit\" class=\"btn btn-primary\" id=\"save-btn\">" + escapeHtml(SAVE_SETTINGS_LABEL) + "</button>");
  lines.push("<button type=\"button\" class=\"btn btn-danger\" data-click-action=\"" + ACTIONS.resetAllToDefaults + "\">Reset All to Defaults</button>");
  lines.push("</div>");

  lines.push("</form>");

  // Backup subtab panel (outside form since it doesn't contain settings inputs).
  lines.push("<div id=\"subtab-backup\" class=\"subtab-panel\" role=\"tabpanel\">");
  lines.push(generateBackupPanel());
  lines.push("</div>");

  // Config path display.
  lines.push(generateSettingsFormFooter());

  return lines.join("\n");
}
