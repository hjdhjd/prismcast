/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * discover.ts: HDHomeRun discovery and lineup endpoints for PrismCast.
 */

import type { Express, Request, Response } from "express";
import { HDHR_FIRMWARE_NAME, HDHR_MANUFACTURER, HDHR_MODEL_NUMBER } from "./identity.ts";
import { escapeXml, formatResolution, getPackageVersion, streamPath } from "../utils/index.ts";
import { CONFIG } from "../config/settings/configuration.ts";
import { buildChannelMap } from "./channelMap.ts";
import { getTunerStates } from "./tunerState.ts";

/* These endpoints implement the HDHomeRun HTTP API that Plex uses to identify, configure, and monitor tuners. Plex auto-detects PrismCast on the LAN through
 * the UDP responder in udp.ts (when CONFIG.hdhr.discoveryEnabled is on) or accepts a manual IP:port via its DVR setup screen. Channels DVR and other HDHR-
 * aware clients may also reach these endpoints; their compatibility is incidental rather than supported, and Channels DVR specifically expects the HTTP
 * control plane on port 80 (see hdhr/emulation.ts for the discovery-flow rationale). The core endpoints are device.xml (UPnP device description), discover.json
 * (device identity), lineup.json (channel lineup), and lineup_status.json (scan status). Additional endpoints include lineup.post (scan control
 * acknowledgement) and status.json (real-time tuner activity for monitoring dashboards).
 *
 * The stream URLs in lineup.json point to PrismCast's MPEG-TS streaming endpoint on the main HTTP server, not to this HDHR server. The client requests the
 * MPEG-TS stream directly from the main server, which remuxes fMP4 segments to MPEG-TS with codec copy.
 */

/**
 * Tuner status entry for the /status.json endpoint. Active tuners include channel info and signal stats; idle tuners have only Resource.
 */
interface TunerStatusEntry {

  // The surface the tuner's capture stream encodes at, as "WIDTHxHEIGHT". PrismCast's own key, which HDHomeRun clients ignore; absent on idle tuners and native
  // streams.
  CaptureSurface?: string;

  // RF tuning frequency in Hz. Always 0 for IP-based tuners.
  Frequency?: number;

  // Tuner identifier (e.g., "tuner0", "tuner1").
  Resource: string;

  // Signal quality percentage (0-100). Always 100 for network streams.
  SignalQualityPercent?: number;

  // Signal strength percentage (0-100). Always 100 for network streams.
  SignalStrengthPercent?: number;

  // Symbol quality percentage (0-100). Always 100 for network streams.
  SymbolQualityPercent?: number;

  // Client IP address receiving the stream.
  TargetIP?: string;

  // Channel display name (e.g., "CNN International").
  VctName?: string;

  // Numeric channel number as string (e.g., "7009").
  VctNumber?: string;
}

/**
 * Resolves the hostname from an incoming request for use in generated URLs. We extract the hostname from the request (which the client already connected
 * to) and combine it with the appropriate port. This ensures URLs work from the client's network perspective.
 * @param req - The Express request object.
 * @returns The hostname (without port) that the client used to connect.
 */
function resolveHostname(req: Request): string {

  // Check X-Forwarded-Host first (reverse proxy scenarios), then fall back to the Host header.
  const forwardedHost = req.get("x-forwarded-host");
  const hostHeader = forwardedHost ? (forwardedHost.split(",")[0] ?? "").trim() : req.get("host");

  if(hostHeader) {

    // Strip port from host header if present (e.g., "192.168.1.100:5004" -> "192.168.1.100").
    const bracketIndex = hostHeader.indexOf("]");

    // Handle IPv6 addresses in brackets (e.g., "[::1]:5004").
    if(bracketIndex !== -1) {

      return hostHeader.substring(0, bracketIndex + 1);
    }

    const colonIndex = hostHeader.lastIndexOf(":");

    return (colonIndex !== -1) ? hostHeader.substring(0, colonIndex) : hostHeader;
  }

  // Fallback to configured server host.
  return CONFIG.server.host;
}

/**
 * Sets up the HDHomeRun discovery and lineup endpoints on the given Express app.
 *
 * Each HTTP surface advertises the port it is bound to, which is why device.xml and discover.json read no configuration value for their base URL: the provider
 * answers with the port of the server handling the request, so the advertisement reaches that server whatever port the configuration names at that instant, an
 * OS-assigned port included. The stream URLs in lineup.json name the main server's port from CONFIG.server.port, a restart-class setting that always holds the
 * running value.
 * @param app - The Express application for the HDHR server.
 * @param boundPort - Reads the port the HTTP server serving these endpoints is bound to, once per request.
 */
export function setupHdhrEndpoints(app: Express, boundPort: () => number): void {

  // GET /device.xml - UPnP device description. HDHR-aware clients (Plex in particular) fetch this during tuner discovery before querying discover.json.
  // Without a valid device.xml response the discovery process may abort silently on stricter clients.
  app.get("/device.xml", (req: Request, res: Response): void => {

    const hostname = resolveHostname(req);
    const baseUrl = "http://" + hostname + ":" + String(boundPort());
    const deviceId = CONFIG.hdhr.deviceId.toUpperCase();

    /* Every value interpolated below is escaped, the compile-time constants included, which is the convention the launchd plist generator follows: escaping at
     * each interpolation point rather than trusting the shape of any particular value. The values outside our control are the ones somebody else supplies:
     * friendlyName is free text the operator types, and baseUrl derives from the client-supplied Host or X-Forwarded-Host header that resolveHostname reads
     * without sanitizing, so an unescaped ampersand or angle bracket from either source yields a document a client cannot parse. Escaping the constants costs
     * nothing and means changing one of them can never reintroduce that.
     */
    const xml = [
      "<?xml version=\"1.0\" encoding=\"UTF-8\"?>",
      "<root xmlns=\"urn:schemas-upnp-org:device-1-0\">",
      "  <specVersion>",
      "    <major>1</major>",
      "    <minor>0</minor>",
      "  </specVersion>",
      "  <URLBase>" + escapeXml(baseUrl) + "</URLBase>",
      "  <device>",
      "    <deviceType>urn:schemas-upnp-org:device:MediaServer:1</deviceType>",
      "    <friendlyName>" + escapeXml(CONFIG.hdhr.friendlyName) + "</friendlyName>",
      "    <manufacturer>" + escapeXml(HDHR_MANUFACTURER) + "</manufacturer>",
      "    <modelName>" + escapeXml(HDHR_MODEL_NUMBER) + "</modelName>",
      "    <modelNumber>" + escapeXml(HDHR_MODEL_NUMBER) + "</modelNumber>",
      "    <serialNumber>" + escapeXml(deviceId) + "</serialNumber>",
      "    <UDN>uuid:" + escapeXml(deviceId) + "</UDN>",
      "  </device>",
      "</root>"
    ].join("\n");

    res.set("Content-Type", "text/xml");
    res.send(xml);
  });

  // GET /discover.json - Device identity and capabilities. Clients use this to identify the tuner model, determine concurrent stream capacity, and locate the
  // lineup endpoint.
  app.get("/discover.json", (req: Request, res: Response): void => {

    const hostname = resolveHostname(req);
    const baseUrl = "http://" + hostname + ":" + String(boundPort());

    // The response follows the HDHomeRun HTTP API format that Plex expects. DeviceAuth must be non-empty; we use the DeviceID since there is no DRM context.
    // Identity strings come from hdhr/identity.ts so a future model swap is a single-file edit.
    res.json({

      BaseURL: baseUrl,
      DeviceAuth: CONFIG.hdhr.deviceId.toUpperCase(),
      DeviceID: CONFIG.hdhr.deviceId.toUpperCase(),
      FirmwareName: HDHR_FIRMWARE_NAME,
      FirmwareVersion: getPackageVersion(),
      FriendlyName: CONFIG.hdhr.friendlyName,
      LineupURL: baseUrl + "/lineup.json",
      Manufacturer: HDHR_MANUFACTURER,
      ModelNumber: HDHR_MODEL_NUMBER,
      TunerCount: CONFIG.streaming.maxConcurrentStreams
    });
  });

  // GET /lineup.json - Channel lineup with stream URLs. Each entry maps a numeric channel number to an MPEG-TS stream URL on the main PrismCast server. The
  // client requests the MPEG-TS stream directly from the main server when tuning a channel.
  app.get("/lineup.json", (req: Request, res: Response): void => {

    const hostname = resolveHostname(req);
    const mainBaseUrl = "http://" + hostname + ":" + String(CONFIG.server.port);
    const channelMap = buildChannelMap();

    /* The codec fields are fixed labels rather than a reading of each channel's stream. SiliconDust's HTTP API documents neither field, and of the clients that
     * read a lineup, Jellyfin and Emby take them as the stream's stated codecs only until their own probe of the stream replaces them, Channels DVR stores
     * them, and Kodi and tvheadend ignore them...what Plex does with them is not known. The stream is the authority on its own codecs: the MPEG-TS route copies
     * a capture's video, H.264 or HEVC, with its AAC audio, and a native relay carries its source's. The labels stay fixed because Plex, the client this lineup
     * serves, plays under them, and a label that followed the capture codec would be an input to Plex that no measurement covers.
     */
    const lineup = channelMap.map((entry) => ({

      AudioCodec: "AAC",
      GuideName: entry.name,
      GuideNumber: String(entry.number),
      HD: 1,
      URL: mainBaseUrl + streamPath("mpegts", entry.key),
      VideoCodec: "H264"
    }));

    res.json(lineup);
  });

  // GET /lineup_status.json - Channel scan status. Clients check this during tuner setup. We return a static response indicating scan is complete since PrismCast's
  // channels are configured, not scanned.
  app.get("/lineup_status.json", (_req: Request, res: Response): void => {

    res.json({

      ScanInProgress: 0,
      ScanPossible: 1,
      Source: "Cable",
      SourceList: ["Cable"]
    });
  });

  // POST /lineup.post - Channel scan control. Some clients (Plex during initial setup is the common case) POST scan=start here. We return 200 OK since
  // PrismCast's channels are statically configured and scanning is not applicable.
  app.post("/lineup.post", (_req: Request, res: Response): void => {

    res.sendStatus(200);
  });

  // GET /status.json - Tuner status. Returns a JSON array with one entry per tuner slot. Active tuners include channel info and signal stats; idle tuners have only
  // Resource. Monitoring dashboards (Home Assistant, Homepage) poll this endpoint to display real-time tuner activity. The slot-indexed projection comes from
  // getTunerStates - the same SSOT the UDP Get handlers use - so any change to channel-merge or fallback logic lands in one place.
  app.get("/status.json", (_req: Request, res: Response): void => {

    const tuners: TunerStatusEntry[] = getTunerStates().map((state) => {

      // Idle slots carry only the resource name; active slots include signal stats hardcoded at 100 (network streams have no analog signal quality), plus
      // channel and client information whenever the underlying TunerState provides it.
      if(!state.active) {

        return { Resource: state.resource };
      }

      return {

        Frequency: 0,
        Resource: state.resource,
        SignalQualityPercent: 100,
        SignalStrengthPercent: 100,
        SymbolQualityPercent: 100,
        // The channelNumber guard checks (!== null) rather than truthiness because null is the only absent-sentinel this field carries, so a channel number of 0
        // is still sent, whether or not one is ever assigned. The name and address are null when absent, and their truthiness check also drops an empty string,
        // so the entry never sends an empty VctName or TargetIP.
        ...((state.channelNumber !== null) ? { VctNumber: String(state.channelNumber) } : {}),
        ...(state.channelName ? { VctName: state.channelName } : {}),
        ...(state.clientAddress ? { TargetIP: state.clientAddress } : {}),

        // PrismCast's own key, which HDHomeRun clients ignore: the surface an active capture stream encodes at, for a monitoring dashboard to show.
        ...(state.captureSurface ? { CaptureSurface: formatResolution(state.captureSurface.width, state.captureSurface.height) } : {})
      };
    });

    res.json(tuners);
  });
}
