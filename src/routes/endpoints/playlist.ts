/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * playlist.ts: M3U playlist route for PrismCast.
 */

import type { ChannelSortField, SortDirection } from "../../types/index.ts";
import type { Express, Request, Response } from "express";
import { FALLBACK_OPTION_REFUSAL, readFallbackOff } from "../../streaming/requests/hls.ts";
import { VALID_SORT_FIELDS, isChannelSortField, sortChannels } from "../../config/channels/channelSort.ts";
import { getActiveTagVocabulary, getChannelEffectiveTags } from "../../config/channels/tagRegistry.ts";
import { getAllServiceTags, getFirstSource, getServiceTagForChannel, getSourceListTag } from "../../config/services/services.ts";
import { readTextField, streamPath } from "../../utils/index.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import { PLAYLIST_FILTER } from "./playlist.shared.ts";
import { escapeM3uAttribute } from "../../utils/m3u.ts";
import { getAllChannels } from "../../config/channels/userChannels.ts";
import { getProfileForChannel } from "../../config/profiles/profiles.ts";
import { sendValidationError } from "../config/http/envelope.ts";
import { tagsMatch } from "../../config/channels/tags.ts";

/* The playlist endpoint generates an M3U playlist in Channels DVR format. The playlist includes all available channels (both video player and static capture) with
 * their stream URLs dynamically constructed from the request host header so the playlist works regardless of how the server is accessed.
 */

// Include/Exclude Filter.

/* A parsed include/exclude filter specifies which items to include or exclude based on a set of string tags. In include mode, only items matching at least one of
 * the specified tags are included. In exclude mode, items matching any of the specified tags are excluded. Used by both service filtering (?service=) and tag
 * filtering (?tag=) with different validation sources.
 */
interface IncludeExcludeFilter {

  readonly exclude: boolean;
  readonly tags: string[];
}

/**
 * Parses and validates an include/exclude filter query parameter. The parameter is a comma-separated list of values with optional `-` prefix for exclusion mode,
 * the separator and the mark read from PLAYLIST_FILTER, the syntax the page's playlist address hint composes by. All values must be either include (no prefix)
 * or exclude (`-` prefix) - mixing is not allowed. Values are case-insensitive and validated against a known set.
 * @param param - The raw query parameter string (e.g., "sports,news" or "-kids").
 * @param entityName - Human-readable name for error messages (e.g., "service tag", "tag").
 * @param knownValues - Array of valid values to validate against.
 * @param unknownError - The sentence the filter answers when it holds a value knownValues lacks.
 * @returns An object with `filter` on success, or `error` with a descriptive message and `validTags` list on failure.
 */
function parseIncludeExcludeFilter(param: string, entityName: string, knownValues: string[],
  unknownError: string): { error: string; validTags: string[] } | { filter: IncludeExcludeFilter } {

  const tokens = param.split(PLAYLIST_FILTER.separator).map((t) => t.trim().toLowerCase()).filter((t) => t.length > 0);

  if(tokens.length === 0) {

    return { error: "Empty " + entityName + " filter.", validTags: [] };
  }

  // Classify tokens as include or exclude based on the `-` prefix.
  const excludeTokens: string[] = [];
  const includeTokens: string[] = [];

  for(const token of tokens) {

    if(token.startsWith(PLAYLIST_FILTER.excludeMark)) {

      excludeTokens.push(token.slice(PLAYLIST_FILTER.excludeMark.length));
    } else {

      includeTokens.push(token);
    }
  }

  // Reject mixed mode - all tokens must be either include or exclude.
  if((excludeTokens.length > 0) && (includeTokens.length > 0)) {

    return { error: "Cannot mix include and exclude " + entityName + " filters. Use either \"a,b\" (include) or \"-a,-b\" (exclude).", validTags: [] };
  }

  const isExclude = excludeTokens.length > 0;
  const filterTags = isExclude ? excludeTokens : includeTokens;

  // Validate all values against the known set. Tokens are already lowercased, so normalize known values for case-insensitive comparison.
  const knownSet = new Set(knownValues.map((v) => v.toLowerCase()));
  const filterSet = new Set(filterTags);

  if(!filterSet.isSubsetOf(knownSet)) {

    return { error: unknownError, validTags: knownValues.toSorted() };
  }

  return { filter: { exclude: isExclude, tags: filterTags } };
}

/**
 * Parses a service filter by validating against known service tags.
 * @param param - The raw query parameter string (e.g., "yttv,sling" or "-hulu,-sling").
 * @returns An object with `filter` on success, or `error` with a descriptive message and `validTags` list on failure.
 */
function parseServiceFilter(param: string): { error: string; validTags: string[] } | { filter: IncludeExcludeFilter } {

  return parseIncludeExcludeFilter(param, "service tag", getAllServiceTags().map((p) => p.tag), "Each service in the playlist URL must be one PrismCast offers.");
}

/**
 * Parses a tag filter by validating against the active tag vocabulary.
 * @param param - The raw query parameter string (e.g., "sports,news" or "-kids").
 * @returns An object with `filter` on success, or `error` with a descriptive message and `validTags` list on failure.
 */
function parseTagFilter(param: string): { error: string; validTags: string[] } | { filter: IncludeExcludeFilter } {

  return parseIncludeExcludeFilter(param, "tag", getActiveTagVocabulary(), "Each tag in the playlist URL must be one the tag manager holds.");
}

/**
 * Resolves the base URL from an incoming request by examining headers in priority order. This ensures that playlist URLs and other generated links use the same
 * host and protocol that the client used to connect, even when behind a reverse proxy. The resolution order is:
 *
 * 1. X-Forwarded-Host header (set by reverse proxies like nginx, Traefik)
 * 2. Host header (standard HTTP/1.1 header)
 * 3. Fallback to configured server host and port
 *
 * For protocol, Express's req.protocol already respects X-Forwarded-Proto when trust proxy is enabled.
 *
 * @param req - The Express request object.
 * @returns The base URL (e.g., "http://localhost:5589" or "https://myserver.example.com").
 */
export function resolveBaseUrl(req: Request): string {

  // Express's req.protocol already handles X-Forwarded-Proto when trust proxy is enabled, so we can use it directly.
  const protocol = req.protocol;

  // Check X-Forwarded-Host first (may contain multiple hosts if proxied through multiple layers, take the first one). Then fall back to the standard Host header,
  // and finally to the configured server settings.
  const forwardedHost = req.get("x-forwarded-host");
  const host = forwardedHost ? (forwardedHost.split(",")[0] ?? "").trim() : req.get("host");
  const fallbackHost = CONFIG.server.host + ":" + String(CONFIG.server.port);

  // We fall back on an empty host rather than just a nullish one. A present-but-empty X-Forwarded-Host (for example "  " or ",") trims its first entry to "", which
  // is non-nullish and would slip past ??, producing a hostless "http:///hls/..." URL. Guarding on truthiness collapses both the undefined and empty-string cases
  // onto the configured server settings.
  // eslint-disable-next-line @typescript-eslint/prefer-nullish-coalescing -- an empty-string host must fall back; ?? would let "" through and emit a hostless URL.
  const resolvedHost = host || fallbackHost;

  return protocol + "://" + resolvedHost;
}

/**
 * The options a playlist request sets, each validated by the endpoint before the playlist is generated.
 */
interface PlaylistOptions {

  // The sort direction, overriding the saved one.
  readonly direction?: SortDirection;

  // Whether every listed channel's stream URL carries fallback=off, under which a tune of the channel tries its first source alone.
  readonly fallbackOff?: boolean;

  // The service filter, read against each channel's first source. In include mode only a channel whose first source matches a tag is listed, and in exclude mode
  // a channel whose first source matches any tag is left out.
  readonly serviceFilter?: IncludeExcludeFilter;

  // The sort field, overriding the saved one, validated against VALID_SORT_FIELDS.
  readonly sort?: ChannelSortField;

  // The tag filter, read against each channel's effective organizational tags in the same modes. Tag and service filters compose via intersection.
  readonly tagFilter?: IncludeExcludeFilter;
}

/**
 * Generates the M3U playlist content the playlist endpoint serves. The playlist includes all configured video channels with their
 * stream URLs dynamically constructed from the provided base URL.
 * @param baseUrl - The base URL to use for stream URLs (e.g., "http://localhost:5589").
 * @param options - The request's filters, sort and fallback option, each optional.
 * @returns The M3U playlist content.
 */
export function generatePlaylistContent(baseUrl: string, { direction, fallbackOff = false, serviceFilter, sort, tagFilter }: PlaylistOptions = {}): string {

  const channels = getAllChannels();
  const lines = [ "#EXTM3U", "" ];
  const sortField = sort ?? CONFIG.channels.channelSortField;
  const sortDir = direction ?? CONFIG.channels.channelSortDirection;

  // Sort channel entries using the specified (or saved) sort field and direction. Default is name ascending. Iterating entries rather than keys keeps channel
  // references fully typed throughout the loop, avoiding repeated Record lookups that noUncheckedIndexedAccess flags as possibly-undefined.
  const channelEntries = sortChannels(Object.entries(channels), { direction: sortDir, field: sortField, read: ([ key, channel ]) => ({ channel, key }) });

  for(const [ name, channel ] of channelEntries) {

    // Apply the service filter if specified.
    if(serviceFilter) {

      // The filter reads the first source's own tag or the tag the list ranks it under, so a saved ?service=usa keeps its channels and ?service=direct also finds a
      // channel's own website.
      const firstSource = getFirstSource(name);
      const hasMatch = serviceFilter.tags.includes(getServiceTagForChannel(firstSource)) || serviceFilter.tags.includes(getSourceListTag(firstSource));

      // In include mode, skip channels whose first source doesn't match any filter tag. In exclude mode, skip channels whose first source matches.
      if(serviceFilter.exclude ? hasMatch : !hasMatch) {

        continue;
      }
    }

    // Compute effective tags once per channel - used for both the tag filter check and M3U attribute generation. Tags are intersected with the active vocabulary
    // so deleted tags are invisible.
    const effectiveTags = getChannelEffectiveTags(channel);

    // Apply the tag filter if specified. Filter tags are lowercase (normalized by parseIncludeExcludeFilter), so compare case-insensitively.
    if(tagFilter) {

      const hasMatch = tagFilter.tags.some((filterTag) => effectiveTags.some((t) => tagsMatch(t, filterTag)));

      // In include mode, skip channels that don't have any matching tag. In exclude mode, skip channels that have a matching tag.
      if(tagFilter.exclude ? hasMatch : !hasMatch) {

        continue;
      }
    }

    // We use the channel key as the channel-id and the guide title, falling back to the channel name and then to the channel key, for display. HLS URLs are used
    // for Channels DVR compatibility. With fallback off, each URL carries the option, so a tune of the channel tries its first source alone.
    const displayName = channel.guideTitle ?? channel.name ?? name;
    const streamUrl = baseUrl + streamPath("hls", name) + (fallbackOff ? "?fallback=off" : "");

    // Build the EXTINF line with required channel-id attribute and tvg-name for the friendly display name. Include channel-number when the user has specified one,
    // tvc-guide-stationid for Gracenote guide data when a stationId is defined, tvg-shift for EPG time offset, tvg-logo for custom channel logos, and group-title
    // for organizational tags (semicolon-delimited for IPTV middleware compatibility). Every user-controlled attribute value flows through escapeM3uAttribute so
    // an embedded double-quote, backslash, or line break cannot terminate the attribute early or break the EXTINF line. Structurally server-controlled values
    // (the channel key, numeric channelNumber and tvgShift, and the fixed placeholders constant) skip the helper because validation guarantees they cannot carry
    // those characters.
    const channelNumberAttr = channel.channelNumber ? " channel-number=\"" + String(channel.channelNumber) + "\"" : "";
    const groupTitleAttr = (effectiveTags.length > 0) ? " group-title=\"" + escapeM3uAttribute(effectiveTags.join(";")) + "\"" : "";
    const logoAttr = channel.logoUrl ? " tvg-logo=\"" + escapeM3uAttribute(channel.logoUrl) + "\"" : "";
    const stationIdAttr = channel.stationId ? " tvc-guide-stationid=\"" + escapeM3uAttribute(channel.stationId) + "\"" : "";
    const tvgShiftAttr = (channel.tvgShift !== undefined) ? " tvg-shift=\"" + String(channel.tvgShift) + "\"" : "";

    // For channels without EPG data, emit tvc-guide-tags so Channels DVR's Automatic Channels can filter on them. Static page channels also get
    // tvc-guide-placeholders to provide a 24-hour guide block since they display persistent content without time-based programming.
    let tvcTagsAttr = "";
    let tvcPlaceholdersAttr = "";

    if(!channel.stationId) {

      if(effectiveTags.length > 0) {

        tvcTagsAttr = " tvc-guide-tags=\"" + escapeM3uAttribute(effectiveTags.join(", ")) + "\"";
      }

      const { profile } = getProfileForChannel(channel);

      if(profile.staticCapture) {

        tvcPlaceholdersAttr = " tvc-guide-placeholders=\"86400\"";
      }
    }

    // The channel-id value is the iteration key (validated to /^[a-z0-9-]+$/ at the input boundary), so it cannot carry the structural characters that
    // escapeM3uAttribute exists to neutralize. We embed it directly. The comma-suffix display name is M3U's terminator-by-end-of-line position rather than a
    // quoted attribute, so backslash and double-quote are legal there and pass through verbatim - users see the original characters in their guide; only literal
    // CR/LF (which would split the EXTINF across multiple lines) gets collapsed to a single space.
    const attrs = "#EXTINF:-1 channel-id=\"" + name + "\"" + channelNumberAttr + groupTitleAttr + logoAttr + " tvg-name=\"" + escapeM3uAttribute(displayName) +
      "\"" + stationIdAttr + tvcPlaceholdersAttr + tvcTagsAttr + tvgShiftAttr;
    const extinfLine = attrs + "," + displayName.replace(/[\r\n]+/g, " ");

    lines.push(extinfLine);
    lines.push(streamUrl);
    lines.push("");
  }

  return lines.join("\n");
}

// Valid sort direction values for query parameter validation.
const VALID_SORT_DIRECTIONS = new Set<SortDirection>([ "asc", "desc" ]);

/**
 * Reads whether a requested sort direction is one the playlist sorts in, narrowing it to a SortDirection so the endpoint uses it without a cast.
 * @param value - The requested sort direction.
 * @returns True when VALID_SORT_DIRECTIONS holds the value.
 */
function isSortDirection(value: string): value is SortDirection {

  // The set is read through a ReadonlySet<string> view, as isChannelSortField reads its own, so the check takes the unchecked string without a cast.
  const directions: ReadonlySet<string> = VALID_SORT_DIRECTIONS;

  return directions.has(value);
}

// The sentence a playlist link carrying the provider parameter is refused with.
const PROVIDER_PARAMETER_REFUSAL = "The playlist's service filter is the service parameter.";

/**
 * Creates the playlist endpoint that serves an M3U playlist in Channels DVR format. The playlist lists all configured channels with their stream URLs, allowing
 * Channels DVR to import them as custom channels. The endpoint dynamically constructs URLs using the request host header so the playlist works regardless of how
 * the server is accessed (localhost, IP address, or hostname).
 * @param app - The Express application.
 */
export function setupPlaylistEndpoint(app: Express): void {

  // GET /playlist - Returns the M3U playlist file. Supports optional query parameters: ?service= for filtering by streaming service, ?tag= for filtering by
  // organizational tags, ?sort= for sort field override, ?direction= for sort direction override, and ?fallback=off for tuning each channel's first source alone.
  app.get("/playlist", (req: Request, res: Response): void => {

    const baseUrl = resolveBaseUrl(req);
    const serviceParam = readTextField(req.query["service"]);
    const tagParam = readTextField(req.query["tag"]);
    const sortParam = readTextField(req.query["sort"]) || undefined;
    const directionParam = readTextField(req.query["direction"]).toLowerCase() || undefined;
    const fallbackOff = readFallbackOff(req.query["fallback"]);
    let serviceFilter: IncludeExcludeFilter | undefined;
    let tagFilter: IncludeExcludeFilter | undefined;

    // A saved playlist link can carry provider where the service filter belongs. A parameter the endpoint does not read is ignored, which would answer such a
    // link with every channel and its filter dropped without a word, so this one is refused with the sentence that names the parameter to use.
    if(req.query["provider"] !== undefined) {

      sendValidationError(res, PROVIDER_PARAMETER_REFUSAL);

      return;
    }

    // Parse and validate the service filter if specified.
    if(serviceParam) {

      const result = parseServiceFilter(serviceParam);

      if("error" in result) {

        sendValidationError(res, { error: result.error, validTags: result.validTags });

        return;
      }

      serviceFilter = result.filter;
    }

    // Parse and validate the tag filter if specified.
    if(tagParam) {

      const result = parseTagFilter(tagParam);

      if("error" in result) {

        sendValidationError(res, { error: result.error, validTags: result.validTags });

        return;
      }

      tagFilter = result.filter;
    }

    // Validate the sort field if specified.
    if((sortParam !== undefined) && !isChannelSortField(sortParam)) {

      sendValidationError(res, { error: "The sort field must be one of the playlist's sort fields.", validFields: [...VALID_SORT_FIELDS].toSorted() });

      return;
    }

    // Validate the sort direction if specified.
    if((directionParam !== undefined) && !isSortDirection(directionParam)) {

      sendValidationError(res, { error: "The sort direction must be asc or desc.", validDirections: [...VALID_SORT_DIRECTIONS] });

      return;
    }

    // The fallback option takes one value, which turns fallback off for every channel the playlist lists.
    if(fallbackOff === undefined) {

      sendValidationError(res, FALLBACK_OPTION_REFUSAL);

      return;
    }

    const playlist = generatePlaylistContent(baseUrl, { direction: directionParam, fallbackOff, serviceFilter, sort: sortParam, tagFilter });

    res.set("Content-Type", "audio/x-mpegurl");
    res.send(playlist);
  });
}
