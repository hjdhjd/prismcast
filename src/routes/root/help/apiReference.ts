/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * apiReference.ts: The API Reference as data: one table of the documented routes, each group's heading, index line and introduction, the example after the
 * last group, the list of the routes the reference leaves out, and the renderer that composes the reference's blocks, the pieces of Help's API section, from them.
 */

import { BYTES_PER_MEGABYTE, escapeHtml, html, joinMarkup } from "../../../utils/index.ts";
import { DEFAULT_LOG_ENTRIES, MAX_LOG_ENTRIES } from "../../endpoints/logs.ts";
import type { HelpPiecesOf } from "./outline.shared.ts";
import type { Markup } from "../../../utils/index.ts";
import type { Nullable } from "../../../types/index.ts";
import { PLAYLIST_FILTER } from "../../endpoints/playlist.shared.ts";
import { REACTIVITY_BADGES } from "../../config/vocabulary.ts";
import { REQUEST_BODY_LIMIT_BYTES } from "../../http/requestPipeline.ts";
import { getProviderModuleInfo } from "../../../browser/tuning/channelSelection.ts";

/* Every route the app registers is documented by a row of the table or named in the list of internal routes, and an integration row holds the two against
 * the routes the booted app registers, so a route added without a decision on its documentation fails it, and so does a row naming a route that is gone. A
 * row shows the path a person requests, and names the registered path that serves it where the two differ, as the segment rows name the one segment route.
 */

/**
 * A method and a path, as the app registers a route and as a row of the reference shows one.
 */
export interface RouteKey {

  readonly method: "DELETE" | "GET" | "PATCH" | "POST" | "PUT";
  readonly path: string;
}

/**
 * A group of the reference: its heading's id, the id of its piece of Help's API section, which the index links to and an address names, its heading, its line in
 * the index, and the introduction its section opens with, where it has one.
 */
interface ApiGroup {

  readonly id: Exclude<HelpPiecesOf<"api">, "api">;
  readonly index: string;
  readonly intro: Nullable<string>;
  readonly title: string;
}

// The groups, in the order the index lists them and the reference shows them.
const API_GROUPS = [

  { id: "api-streaming", index: "HLS and MPEG-TS video streams.", intro: null, title: "Streaming" },
  { id: "api-playlist", index: "M3U playlist for Channels DVR.", intro: null, title: "Playlist" },
  { id: "api-channels", index: "Add, edit, import, and toggle channel definitions.", intro: "Channel definitions, import/export, and predefined channel management.",
    title: "Channels" },
  { id: "api-services", index: "Channel discovery, the service list, and channel source orders.",
    intro: "Channel discovery, the service list, and channel source orders.", title: "Services" },
  { id: "api-profiles", index: "Custom site profiles and service packs.", intro: "Custom site profiles and service pack distribution. Profiles define how " +
    "PrismCast interacts with a streaming site. Service packs bundle profiles, domain mappings, and optional channels for sharing across instances.",
  title: "Profiles" },
  { id: "api-auth", index: "TV provider login sessions.", intro: null, title: "Login" },
  { id: "api-management", index: "List channels, view and control active streams.", intro: null, title: "Management" },
  { id: "api-settings", index: "Save, export, and import settings.", intro: "Server settings and backup.", title: "Settings" },
  { id: "api-diagnostics", index: "Health checks, logs, and real-time monitoring.", intro: null, title: "Diagnostics" }
] as const satisfies readonly ApiGroup[];

/**
 * A documented route: the method and the path a person requests, the group it is documented under, what it does as markup, whether its endpoint links to the
 * route, which a route a browser can open shows, and the registered path that serves it where that differs from the path shown.
 */
export interface ApiRoute extends RouteKey {

  readonly description: Markup;
  readonly group: (typeof API_GROUPS)[number]["id"];
  readonly linked?: true;
  readonly served?: string;
}

/**
 * The documented routes, in the order each group shows them. A description reads each value it names from the value's source as the reference renders, the
 * service slugs among them, so the table is composed at each render.
 * @returns The documented routes.
 */
export function apiRoutes(): readonly ApiRoute[] {

  return [

    // Streaming.
    { description: html("HLS playlist for a named channel. Example: <code>/hls/nbc/stream.m3u8</code>"), group: "api-streaming", method: "GET",
      path: "/hls/:name/stream.m3u8" },
    { description: html("fMP4 initialization segment containing codec configuration."), group: "api-streaming", method: "GET", path: "/hls/:name/init.mp4",
      served: "/hls/:name/:segment" },
    { description: html("fMP4 media segment containing audio/video data."), group: "api-streaming", method: "GET", path: "/hls/:name/:segment.m4s",
      served: "/hls/:name/:segment" },
    { description: html("Stream any URL without creating a channel definition. Pass the URL as <code>?url=&lt;url&gt;</code>. ",
      "Advanced: <code>&amp;profile=</code> overrides auto-detection, <code>&amp;selector=</code> picks a channel on multi-channel sites, ",
      "<code>&amp;clickToPlay=true</code> clicks the video to start playback, <code>&amp;clickSelector=</code> specifies a play button element to click ",
      "(implies clickToPlay)."), group: "api-streaming", method: "GET", path: "/play" },
    { description: html("MPEG-TS stream for HDHomeRun-compatible clients (e.g., Plex). Remuxes fMP4 to MPEG-TS with codec copy."), group: "api-streaming",
      method: "GET", path: "/stream/:name" },

    // Playlist.
    { description: html("M3U playlist of all channels in Channels DVR format. Use this URL when adding PrismCast as a custom channel source. ",
      "Optional query parameters: ",
      "<code>?service=</code> keeps the channels whose first source in your order is one of these services, ahead of any source PrismCast tries last because it ",
      "cannot play right now. On its own, it does not change which service a tune uses. ",
      "Examples: <code>?service=yttv</code>, <code>?service=yttv", PLAYLIST_FILTER.separator, "sling</code>, <code>?service=", PLAYLIST_FILTER.excludeMark,
      "hulu</code>. ",
      "<code>?fallback=off</code> tunes each listed channel from the first source in your order alone, with no fallback to another source, so a channel whose first ",
      "source cannot play fails at once with the reason. The playlist lists the same channels with or without it. ",
      "<code>?sort=</code> overrides sort field (<code>name</code>, <code>key</code>, <code>channelNumber</code>, <code>service</code>,",
      "<code>profile</code>, <code>stationId</code>, <code>channelSelector</code>). ",
      "<code>?direction=</code> overrides sort direction (<code>asc</code> or <code>desc</code>). ",
      "<code>?tag=</code> keeps the channels with any of the listed tags, or leaves them out when each starts with <code>", PLAYLIST_FILTER.excludeMark, "</code>. ",
      "All parameters are optional and can be combined."), group: "api-playlist", linked: true, method: "GET", path: "/playlist" },

    // Channels.
    { description: html("Create a new user channel. Body is the channel object (<code>key</code>, <code>name</code>, <code>url</code>, and optional fields). ",
      "Returns a channel table patch and a <code>serviceWarning</code> when the new channel's service isn't on your list."), group: "api-channels",
    method: "POST", path: "/config/channels" },
    { description: html("Save a channel. Body holds its identity fields, and optionally sources, order, off, anchors, automaticRanking, reset and remove. Each entry of ",
      "<code>sources</code> is <code>{ \"channelSelector\": \"\", \"key\": \"nbc-hulu\", \"profile\": \"\", \"url\": \"https://www.hulu.com/live\" }</code>. ",
      "<code>anchors</code> maps a source to <code>true</code> or <code>false</code> as <code>PUT /config/channels/:key/sources</code> takes it. For predefined ",
      "channels, the handler computes a delta against the canonical definition. A top-level <code>url</code>, <code>profile</code> or <code>channelSelector</code> ",
      "is refused."), group: "api-channels", method: "PUT", path: "/config/channels/:key" },
    { description: html("Partial update from inline cell edits. Body contains exactly one of <code>channelNumber</code>, <code>hdhrEnabled</code>, ",
      "<code>stationId</code>, or <code>tags</code>. A typed value sets the field; <code>null</code> clears it."), group: "api-channels", method: "PATCH",
    path: "/config/channels/:key" },
    { description: html("Delete a user channel. Fails if the key is not a user-defined channel. If a predefined version exists with the same key, the returned patch ",
      "replaces the row with the predefined original."), group: "api-channels", method: "DELETE", path: "/config/channels/:key" },
    { description: html("Remove a predefined channel's changes, keeping every source you added."), group: "api-channels", method: "POST",
      path: "/config/channels/:key/revert" },
    { description: html("Undo a change to the channels. A channel's delete or revert, the M3U import, the bulk channel numbers, the bulk HDHomeRun lineup, the bulk ",
      "tags and a tag's delete return the change they made in <code>previous</code>, signed text that only this run of PrismCast accepts. Body: ",
      "<code>{ \"previous\": \"...\" }</code>. Each entry returns while nothing has taken its place since, and the answer counts what was restored and what was ",
      "passed over."), group: "api-channels", method: "POST", path: "/config/channels/restore" },
    { description: html("Undo a change a Quick Actions box made. <code>POST /config/channels/bulk-toggle-predefined</code>, which the boxes send, returns the ",
      "channels it turned off and on in <code>previous</code>, signed text that only this run of PrismCast accepts. Body: <code>{ \"previous\": \"...\" }</code>. ",
      "Each of those channels goes back to how it stood before, over whatever a later change left, and one already standing so is passed over; the answer counts ",
      "what went back and what was passed over."), group: "api-channels", method: "POST", path: "/config/channels/restore-predefined" },
    { description: html("Export the channels you added, your changes to predefined channels, and each channel's source order, switches and anchors as a JSON file ",
      "download."), group: "api-channels", linked: true, method: "GET", path: "/config/channels/export" },
    { description: html("Import channels from JSON, replacing all existing user channels, and their source orders when the file holds them."), group: "api-channels",
      method: "POST", path: "/config/channels/import" },
    { description: html("Import channels from M3U playlist. Body: <code>{ \"content\": \"...\", \"conflictMode\": \"skip\" | \"replace\" }</code>"),
      group: "api-channels", method: "POST", path: "/config/channels/import-m3u" },
    { description: html("Enable or disable a single predefined channel. Body: <code>{ \"key\": \"nbc\", \"enabled\": true }</code>. ",
      "Response includes <code>counts</code> with enabled/total for all, east, and pacific scopes."), group: "api-channels", method: "POST",
    path: "/config/channels/toggle-predefined" },
    { description: html("Enable or disable predefined channels by scope. Body: <code>{ \"enabled\": true, \"scope\": \"all\" | \"pacific\" | \"east\" }</code>. ",
      "Response includes <code>counts</code> with enabled/total for all, east, and pacific scopes."), group: "api-channels", method: "POST",
    path: "/config/channels/bulk-toggle-predefined" },
    { description: html("Update channel table display preferences: sort field, sort direction, and visible optional columns. ",
      "Body: <code>{ \"sortField\": \"name\", \"sortDirection\": \"asc\", \"visibleColumns\": [\"channelNumber\", \"stationId\"] }</code>. ",
      "All fields are optional. Persists to the settings file."), group: "api-channels", method: "POST", path: "/config/channels/display-prefs" },

    // Services.
    { description: html("Discover all available channels for a service. Returns a JSON array of channel objects with <code>name</code>, <code>channelSelector</code>, ",
      "and optional <code>affiliate</code> and <code>tier</code> fields. Service slugs: ",
      joinMarkup(getProviderModuleInfo().map((provider) => provider.slug).toSorted().map((slug) => html("<code>", escapeHtml(slug), "</code>")), ", "),
      ". Returns cached results instantly when a prior tune or discovery call has already ",
      "enumerated the lineup. ",
      "A read that would open a second page of a service first shares a background read of it under way, or waits up to about two minutes for the other ",
      "page to close. ",
      "Add <code>?refresh=true</code> to ask for a fresh read of the guide rather than the cached lineup; ",
      "the cached lineup is kept until a read succeeds and replaces it. ",
      "When a refresh's walk finds nothing, reads short of the whole lineup or fails, the background read it shares fails, the other page of the service stays open ",
      "past that wait, or PrismCast is shutting down, the refresh answers the cached lineup when there is one, with the response header ",
      "<code>X-PrismCast-Refresh: incomplete</code>. ",
      "While a service is marked as needing a login, nothing is cached and no read of it is running, a read without <code>refresh=true</code> answers an empty list ",
      "at once without walking the guide, and a read that reaches the service's login page answers the same way; each carries the response header ",
      "<code>X-PrismCast-Login: needed</code>, which a refresh that answers the cached lineup carries beside <code>X-PrismCast-Refresh: incomplete</code>. ",
      "A service whose guide lists channels while signed out, as Sling TV's does, is walked instead and answers the channels it read, with that header when the ",
      "read finds it signed out."), group: "api-services", method: "GET", path: "/services/:slug/channels" },
    { description: html("Set your services, in rank order. Body: <code>{ \"services\": [\"direct\", \"hulu\", \"yttv\"] }</code>. A service can be on the list only ",
      "once. An empty array means no list is saved, and <code>[\"direct\"]</code> the channel websites alone. Each service the new list adds has its channel guide ",
      "read at once, even while a stream runs. Returns the list as written in <code>services</code>, and a channel table patch of every row whose order moved."),
    group: "api-services", method: "POST", path: "/config/service-order" },
    { description: html("Turn automatic ranking on or off for every channel that follows it. Body: <code>{ \"enabled\": true }</code>. Refused until your service ",
      "order is saved. Returns a channel table patch of every row whose order moved."), group: "api-services", method: "POST", path: "/config/automatic-ranking" },
    { description: html("Anchor a service, or release it, for every channel that holds no anchor of its own for its source there. Body: <code>{ \"anchored\": true, ",
      "\"service\": \"hulu\" }</code>. An anchored service's sources keep the place your order gives them under automatic ranking. Refused until your service order ",
      "is saved. Returns a channel table patch of every row whose order moved."), group: "api-services", method: "POST", path: "/config/service-anchors" },
    { description: html("Turn one service's automatic login on or off. Body: <code>{ \"enabled\": true, \"service\": \"hulu\" }</code>. The service is one whose row ",
      "on the Services tab shows an Automatic login or Automatic TV Everywhere login switch: a service PrismCast can log back in with the password Chrome saved, ",
      "Channel Website, Fox One or Discovery Networks. Off by default for every service. Returns the Services panel."), group: "api-services", method: "POST",
    path: "/config/automatic-login" },
    { description: html("Returns the Services panel."), group: "api-services", method: "GET", path: "/config/services-panel" },
    { description: html("Save a channel's whole source order, its switches, its anchors and its automatic-ranking choice. Body: <code>{ \"anchors\": { \"nbc\": true }, ",
      "\"automaticRanking\": true, \"off\": [\"nbc-hulu\"], \"order\": [\"nbc-yttv\", \"nbc\"] }</code>. <code>anchors</code> maps a source to <code>true</code> to ",
      "keep it in the place the order gives it under automatic ranking, or to <code>false</code> to let the ranking move it, for each source whose anchor differs ",
      "from its service's on the Services tab, and replaces the channel's anchors of the sources your list holds. <code>automaticRanking</code> is <code>true</code> ",
      "or <code>false</code> for the channel's own choice, or <code>null</code> to follow the Services tab. A field the body leaves out keeps what is stored."),
    group: "api-services", method: "PUT", path: "/config/channels/:key/sources" },
    { description: html("The login panel a channel's login icon opens, with one row per source the channel can tune. Never cached, because it holds each source's ",
      "login as it stands."), group: "api-services", method: "GET", path: "/config/channels/:key/login-panel" },
    { description: html("Clear every channel's own order, switches and anchors, so each follows the service list. Returns what it cleared in <code>previous</code>, ",
      "signed text for <code>POST /config/channels/restore-sources</code>."), group: "api-services", method: "POST", path: "/config/channels/reset-sources" },
    { description: html("Restore the channel orders, switches and anchors a reset cleared. Body: <code>{ \"previous\": \"...\" }</code>, the text the reset returned, ",
      "each channel's entry merging over its current one."), group: "api-services", method: "POST", path: "/config/channels/restore-sources" },
    { description: html("Close the prompt the first visit after an upgrade opens, keeping the service list as it is."), group: "api-services", method: "POST",
      path: "/config/channels/services-prompt-closed" },

    // Profiles.
    { description: html("List all user-defined profiles and domain mappings with associated channel counts."), group: "api-profiles", method: "GET",
      path: "/config/profiles" },
    { description: html("Create or update a user-defined profile with optional domain mappings. Body: <code>{ \"key\": \"myProfile\", ",
      "\"profile\": { \"extends\": \"embeddedPlayer\", ... }, \"domains\": { \"example.com\": { \"profile\": \"myProfile\" } } }</code>"), group: "api-profiles",
    method: "POST", path: "/config/profiles" },
    { description: html("Delete a user-defined profile and its associated domain mappings. Returns what it deleted in <code>previous</code>, signed text for ",
      "<code>POST /config/profiles/restore</code>."), group: "api-profiles", method: "DELETE", path: "/config/profiles/:key" },
    { description: html("Restore a deleted profile and each domain mapping not taken since. Body: <code>{ \"previous\": \"...\" }</code>, the text the delete ",
      "returned. Refused when a profile of that name exists again."), group: "api-profiles", method: "POST", path: "/config/profiles/restore" },
    { description: html("Import a service pack JSON file. Validates profiles, domains, and optional channels. ",
      "Body: <code>{ \"data\": { ... }, \"skipChannels\": false }</code>"), group: "api-profiles", method: "POST", path: "/config/profiles/import" },
    { description: html("Export user profile(s) as a service pack JSON file download. Query params: <code>?profile=key1,key2</code> (required), ",
      "<code>&amp;channels=1</code> (include channels), <code>&amp;domains=0</code> (exclude domains), <code>&amp;name=</code> (pack display name)."),
    group: "api-profiles", method: "GET", path: "/config/profiles/export" },

    // Login.
    { description: html("Start login mode for a channel, a service or a URL. Body: <code>{ \"channel\": \"name\" }</code>, <code>{ \"service\": \"tag\" }</code> or ",
      "<code>{ \"url\": \"...\" }</code>"), group: "api-auth", method: "POST", path: "/auth/login" },
    { description: html("End login mode and close Chrome's login tab. PrismCast then checks the service's login with a fresh read of its guide or its page and ",
      "shows the result on the page."), group: "api-auth", method: "POST", path: "/auth/done" },
    { description: html("Dismiss a service's login alert. Body: <code>{ \"service\": \"tag\" }</code>, or <code>{ \"domain\": \"domain\" }</code> for a site no ",
      "provider owns, such as a channel website. A service's row showing that automatic login stopped stays until a login is confirmed, because a dismissal ",
      "leaves the stop in place, while a channel website's row leaves at a dismissal and shows its stop again the next time the site needs a login."),
    group: "api-auth", method: "POST", path: "/auth/dismiss" },
    { description: html("Get the current login status: whether login mode is active, when it started and the page it opened."), group: "api-auth", linked: true,
      method: "GET", path: "/auth/status" },

    // Management.
    { description: html("List all channels (predefined + user) as JSON with source, enabled status, and channel metadata."), group: "api-management", linked: true,
      method: "GET", path: "/channels" },
    { description: html("List all currently active streams with their ID, channel, URL, duration, and status."), group: "api-management", linked: true,
      method: "GET", path: "/streams" },
    { description: html("Server-Sent Events stream for real-time stream and system status updates."), group: "api-management", method: "GET",
      path: "/streams/status" },
    { description: html("Terminate a specific stream by its numeric ID. Returns 200 on success, 404 if not found."), group: "api-management", method: "DELETE",
      path: "/streams/:id" },

    // Settings.
    { description: html("Save settings. Returns <code>{ success, message, willRestart, deferred, activeStreams, changes, pending }</code>: <code>changes</code> ",
      "lists the settings this save's reconcile applied live and applied to new streams, a retried value included, and the settings this save held for a ",
      "restart or that were refused; <code>pending</code> lists every saved setting the running server has not taken."), group: "api-settings", method: "POST",
    path: "/config" },
    { description: html("Export current settings as a JSON file download."), group: "api-settings", linked: true, method: "GET", path: "/config/export" },
    { description: html("Import settings from JSON. Returns the same fields as POST /config. When running as a service, the server restarts only for settings ",
      "marked ", escapeHtml(REACTIVITY_BADGES.restart.label), "."), group: "api-settings", method: "POST", path: "/config/import" },
    { description: html("Force immediate server restart regardless of active streams. Only works when running as a service."), group: "api-settings",
      method: "POST", path: "/config/restart-now" },

    // Diagnostics.
    { description: html("Health check returning JSON with Chrome's status, memory usage, stream counts, and settings."), group: "api-diagnostics", linked: true,
      method: "GET", path: "/health" },
    { description: html("Recent log entries as JSON. Query params: <code>?lines=N</code> (default ", DEFAULT_LOG_ENTRIES, ", max ", MAX_LOG_ENTRIES,
      "), <code>?level=error|warn|info</code>"), group: "api-diagnostics", linked: true, method: "GET", path: "/logs" },
    { description: html("Server-Sent Events stream for real-time log entries. Query param: <code>?level=error|warn|info</code>"), group: "api-diagnostics",
      method: "GET", path: "/logs/stream" }
  ];
}

/* The routes the reference leaves out: the landing page and the requests its own scripts make, the debug page, the version and upgrade routes, the one that
 * runs the upgrade among them, the page's assets and stylesheets, the preroll's segments, the audio and video playlists a stream's player reads alone, and the
 * Chrome DevTools Protocol proxy. A stream's segments stand in the reference, each documented route naming the route that serves it, so the list holds no
 * stream's segment route.
 */
export const INTERNAL_ROUTES: readonly RouteKey[] = [

  { method: "GET", path: "/" },
  { method: "GET", path: "/config/channels/:key/edit-form" },
  { method: "POST", path: "/config/channels/auto-number" },
  { method: "POST", path: "/config/channels/bulk-tags" },
  { method: "POST", path: "/config/channels/hdhr-bulk" },
  { method: "POST", path: "/config/channels/modify" },
  { method: "POST", path: "/config/channels/setup-completed" },
  { method: "POST", path: "/config/profiles/test" },
  { method: "POST", path: "/config/profiles/test/check" },
  { method: "POST", path: "/config/profiles/test/done" },
  { method: "GET", path: "/config/tags" },
  { method: "POST", path: "/config/tags" },
  { method: "POST", path: "/config/tags/rename" },
  { method: "POST", path: "/config/tags/restore" },
  { method: "DELETE", path: "/config/tags/:tag" },
  { method: "GET", path: "/debug" },
  { method: "POST", path: "/debug" },
  { method: "GET", path: "/version/changelog" },
  { method: "POST", path: "/version/check" },
  { method: "GET", path: "/upgrade/info" },
  { method: "POST", path: "/upgrade" },
  { method: "GET", path: "/apple-touch-icon-120x120.png" },
  { method: "GET", path: "/apple-touch-icon-152x152.png" },
  { method: "GET", path: "/apple-touch-icon-167x167.png" },
  { method: "GET", path: "/apple-touch-icon-180x180.png" },
  { method: "GET", path: "/favicon.ico" },
  { method: "GET", path: "/favicon.png" },
  { method: "GET", path: "/favicon.svg" },
  { method: "GET", path: "/icons/apple-touch-icon-120x120.png" },
  { method: "GET", path: "/icons/apple-touch-icon-152x152.png" },
  { method: "GET", path: "/icons/apple-touch-icon-167x167.png" },
  { method: "GET", path: "/icons/apple-touch-icon-180x180.png" },
  { method: "GET", path: "/icons/favicon-192x192.png" },
  { method: "GET", path: "/icons/favicon-512x512.png" },
  { method: "GET", path: "/icons/favicon.ico" },
  { method: "GET", path: "/icons/icon-maskable-192x192.png" },
  { method: "GET", path: "/icons/icon-maskable-512x512.png" },
  { method: "GET", path: "/icons/icon-maskable.svg" },
  { method: "GET", path: "/logo.png" },
  { method: "GET", path: "/logo.svg" },
  { method: "GET", path: "/manifest.webmanifest" },
  { method: "GET", path: "/static/:token/*path" },
  { method: "GET", path: "/styles/:version/:name.css" },
  { method: "GET", path: "/preroll/:codec/:surface/:cadence/:level/:pass/init.mp4" },
  { method: "GET", path: "/preroll/:codec/:surface/:cadence/:level/:pass/:segment" },
  { method: "GET", path: "/hls/:name/audio.m3u8" },
  { method: "GET", path: "/hls/:name/video.m3u8" },
  { method: "GET", path: "/cdp/json" },
  { method: "GET", path: "/cdp/json/list" },
  { method: "GET", path: "/cdp/json/version" }
];

// The heading row of each group's table, its endpoint column sized by the stylesheet, so every table sets its columns alike.
const ENDPOINT_TABLE_HEAD = html("<tr><th class=\"endpoint\">Endpoint</th><th>Description</th></tr>");

// The example that closes the last group's block.
const HEALTH_EXAMPLE = joinMarkup([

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
], "\n");

/**
 * Composes a route's endpoint as the reference shows it, its method and path as code.
 * @param route - The route.
 * @returns The endpoint's markup.
 */
function endpointOf(route: RouteKey): Markup {

  return html("<code>", escapeHtml(route.method + " " + route.path), "</code>");
}

/**
 * A block of the API Reference, which Help shows as a piece of its API section: the piece's id, its title, and what it holds under the heading Help writes for
 * it, which carries the id the index links to.
 */
export interface ApiReferenceBlock {

  readonly body: Markup;
  readonly id: HelpPiecesOf<"api">;
  readonly title: string;
}

/**
 * Generates the API Reference's blocks: the introduction with the index of every documented route, then one block a group holding its introduction and its
 * table, the last closing with the example.
 * @returns The blocks, in the order the reference shows them.
 */
export function generateApiReferenceBlocks(): ApiReferenceBlock[] {

  const routes = apiRoutes();
  const routesOf = (group: ApiGroup): ApiRoute[] => routes.filter((route) => route.group === group.id);

  const index = joinMarkup([

    "<div class=\"section\">",
    html("<p>PrismCast provides a RESTful HTTP API for streaming, management, and diagnostics. Request bodies are JSON of up to ",
      REQUEST_BODY_LIMIT_BYTES / BYTES_PER_MEGABYTE, " MB, and a route that reads a body refuses a request without one with status 400.</p>"),
    "<div class=\"api-index\">",
    ...API_GROUPS.map((group) => joinMarkup([

      "<div class=\"api-index-group\">",
      html("<a href=\"#", escapeHtml(group.id), "\" class=\"api-index-heading\">", escapeHtml(group.title), "</a>"),
      html("<span class=\"api-index-desc\">", escapeHtml(group.index), "</span>"),
      ...routesOf(group).map((route) => html("<a href=\"#", escapeHtml(group.id), "\">", endpointOf(route), "</a>")),
      "</div>"
    ], "\n")),
    "</div>",
    "</div>"
  ], "\n");

  // Each group's table sits in the shared scroll box, which scrolls it sideways at a phone's width rather than widening the page.
  const groups = API_GROUPS.map((group, position) => ({ body: joinMarkup([

    "<div class=\"section\">",
    ...((group.intro === null) ? [] : [html("<p>", escapeHtml(group.intro), "</p>")]),
    "<div class=\"table-scroll\">",
    "<table>",
    ENDPOINT_TABLE_HEAD,
    ...routesOf(group).map((route) => joinMarkup([

      "<tr>",
      html("<td class=\"endpoint\">", route.linked ? html("<a href=\"", escapeHtml(route.path), "\">", endpointOf(route), "</a>") : endpointOf(route), "</td>"),
      html("<td>", route.description, "</td>"),
      "</tr>"
    ], "\n")),
    "</table>",
    "</div>",
    "</div>",
    ...((position === (API_GROUPS.length - 1)) ? [HEALTH_EXAMPLE] : [])
  ], "\n"), id: group.id, title: group.title }));

  return [ { body: index, id: "api", title: "API Reference" }, ...groups ];
}
