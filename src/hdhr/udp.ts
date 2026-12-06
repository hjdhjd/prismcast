/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * udp.ts: HDHomeRun UDP discovery and control transport for PrismCast.
 *
 * Plex locates HDHomeRun devices on the LAN by broadcasting a Discover request to UDP port 65001 and consuming the unicast replies. The same protocol surface
 * can answer Get requests against this port for device and tuner state. This module owns the responder socket as a self-disposing UdpSurface node: the node
 * binds the socket, dispatches incoming packets through the pure protocol codec and getHandlers dispatch table, and composes replies whose BaseURL field points
 * at the correct LAN-reachable interface address for the requesting client. The pure logic lives in free functions below; the node owns the socket, the captured
 * HTTP-port provider, and the bind/close lifecycle. Other HDHR-aware clients can speak the same protocol; their compatibility is incidental rather than supported
 * (see hdhr/emulation.ts for the Channels DVR port-80 caveat in particular).
 *
 * Lifecycle is driven by the controller in hdhr/emulation.ts, which owns one UdpSurface alongside the HTTP surface. The controller calls ensureUp after the HTTP
 * server is listening (so the BaseURL the reply advertises is actually live) and ensureDown during graceful shutdown and on a live toggle of hdhr.discoveryEnabled.
 * ensureDown is also the node's [Symbol.asyncDispose], so the surface composes uniformly with the rest of the ownership tree. A bind collision on port 65001 (real
 * HDHR or another emulator on the same host) is logged at warn level and treated as graceful "discovery not available" rather than a startup failure - the HTTP
 * HDHR surface keeps working in that scenario, only LAN auto-detect is lost.
 */

import { HDHR_WILDCARD, PACKET_UPGRADE_REQUEST, buildDiscoverReply, buildErrorReply, buildGetReply, parsePacket } from "./protocol.ts";
import { LOG, getPackageVersion, isCategoryEnabled } from "../utils/index.ts";
import type { NetworkInterfaceInfo, NetworkInterfaceInfoIPv4 } from "node:os";
import { CONFIG } from "../config/settings/configuration.ts";
import { HDHR_DEVICE_TYPE_TUNER } from "./identity.ts";
import type { Nullable } from "../types/index.ts";
import type { Socket } from "node:dgram";
import { createSocket } from "node:dgram";
import { formatError } from "../utils/errors/errors.ts";
import { getTunerStates } from "./tunerState.ts";
import { networkInterfaces } from "node:os";
import { resolveGet } from "./getHandlers.ts";

// Standard HDHomeRun discovery port. All HDHR-aware clients hard-code this value, so it is not configurable.
export const HDHR_DISCOVERY_PORT = 65001;

/**
 * Options for UdpSurface.ensureUp. Every caller passes the httpPortProvider, so a Discover reply always advertises the port the HTTP surface is bound to; tests
 * pass an ephemeral port (0) so the kernel picks a free port.
 */
export interface UdpSurfaceOptions {

  // Address to bind the socket on. Defaults to "0.0.0.0" so the socket receives subnet broadcasts on every interface.
  readonly bindAddress?: string;

  // Accessor for the HTTP server's live bound port, used to build the Discover reply's BaseURL. A Discover request is not answered while it returns null.
  readonly httpPortProvider: () => Nullable<number>;

  // UDP port to bind. Defaults to HDHR_DISCOVERY_PORT. Tests pass 0 for an ephemeral port.
  readonly port?: number;
}

/**
 * Why a UdpSurface did not come up: the port its bind asked for and the error the bind raised, which the controller names when it refuses a change.
 */
export interface UdpBindFailure {

  // The error the socket's bind raised, typically EADDRINUSE.
  readonly error: Error;

  // The UDP port the bind asked for.
  readonly port: number;
}

/**
 * A self-disposing HDHomeRun UDP discovery surface. The node owns exactly one responder socket and the captured HTTP-port provider, cycling the socket up and
 * down via ensureUp/ensureDown as the controller reconciles CONFIG.hdhr. ensureDown is exposed as [Symbol.asyncDispose] so the surface composes with the rest of
 * the resource-ownership tree; disposal closes the current socket but leaves the node reusable (a later ensureUp rebinds), because this is owner-bounded, not
 * scope-bounded, disposal.
 */
export interface UdpSurface extends AsyncDisposable {

  // The port the responder socket is bound to, or null when the surface is down. Tests read it, directly and through the controller, to reach a socket bound on an
  // OS-assigned port; production binds the fixed HDHR_DISCOVERY_PORT and never needs to introspect the socket.
  readonly boundPort: Nullable<number>;

  // Closes the responder socket if one is bound, resolving only after the socket is fully released. A no-op when already down. Aliased as [Symbol.asyncDispose].
  ensureDown(): Promise<void>;

  // Binds the responder socket, resolving null once it is bound and the bind failure on a graceful one (typically EADDRINUSE). Safe to call more than once: a
  // second call without an intervening ensureDown resolves null at once.
  ensureUp(options: UdpSurfaceOptions): Promise<Nullable<UdpBindFailure>>;
}

/**
 * Creates an HDHomeRun UDP discovery surface node. The returned object fully owns its socket; nothing outside the closure touches it. ensureUp/ensureDown are the
 * cycling verbs the controller drives; [Symbol.asyncDispose] aliases ensureDown so the surface is a well-formed async-disposable resource.
 * @returns A UdpSurface node.
 */
export function createUdpSurface(): UdpSurface {

  // The active responder socket, owned entirely by this node. Null when the surface is down.
  let socket: Nullable<Socket> = null;

  async function ensureUp(options: UdpSurfaceOptions): Promise<Nullable<UdpBindFailure>> {

    // Safe to call more than once: an already-bound surface is a no-op success. Safe to invoke from both initial startup and live config-change application.
    if(socket !== null) {

      return null;
    }

    // The socket's message handler captures the HTTP-port provider, so every Discover reply this socket sends reads the HTTP surface's live bound port, which is
    // where the HTTP server is actually listening whatever the configuration names.
    const { httpPortProvider } = options;
    const bindAddress = options.bindAddress ?? "0.0.0.0";
    const port = options.port ?? HDHR_DISCOVERY_PORT;

    // We keep reuseAddr false deliberately: a competing binder on the discovery port must surface as EADDRINUSE so the bind-failure handler below can treat it as
    // graceful "discovery unavailable" fallback rather than silently double-binding. Flipping this to true (or dropping it as redundant) would defeat that
    // collision detection.
    const candidate = createSocket({ reuseAddr: false, type: "udp4" });

    candidate.on("message", (msg, rinfo) => {

      // Defensive: catch handler errors so a malformed packet from a buggy client cannot tear down the socket.
      try {

        handlePacket(candidate, msg, rinfo, httpPortProvider);
      } catch(error) {

        LOG.debug("hdhr", "UDP responder swallowed handler error.", { error: formatError(error) });
      }
    });

    const { promise, resolve } = Promise.withResolvers<Nullable<UdpBindFailure>>();

    // Two error handlers, attached at different phases of the socket lifecycle. The bind-failure handler is short-lived: it runs once if bind fails (typically
    // EADDRINUSE), resolves the bind promise with the failure, and is removed on bind success. The runtime-error handler is long-lived: it runs for any socket error
    // that occurs after a successful bind, clears the node's socket reference so a subsequent ensureUp can rebind cleanly, and closes the socket. Splitting the
    // two paths prevents the once-handler from misclassifying a post-bind error as a bind failure (with a misleading "port is already in use" log line) and keeps
    // the node's socket reference from pointing at a closed socket.
    const bindFailureHandler = (error: NodeJS.ErrnoException): void => {

      if(error.code === "EADDRINUSE") {

        LOG.warn("HDHomeRun LAN discovery port %d is already in use. Discovery is disabled; clients can still add PrismCast manually by IP.", port);
      } else {

        LOG.warn("HDHomeRun LAN discovery failed to start: %s. Clients can still add PrismCast manually by IP.", formatError(error));
      }

      candidate.close();
      resolve({ error, port });
    };

    const runtimeErrorHandler = (error: NodeJS.ErrnoException): void => {

      LOG.warn("HDHomeRun LAN discovery encountered a socket error and is now disabled: %s.", formatError(error));

      if(socket === candidate) {

        socket = null;
      }

      candidate.close();
    };

    candidate.once("error", bindFailureHandler);

    candidate.bind(port, bindAddress, () => {

      const address = candidate.address();

      socket = candidate;
      candidate.removeListener("error", bindFailureHandler);
      candidate.on("error", runtimeErrorHandler);
      LOG.info("HDHomeRun LAN discovery is now responding on UDP %s:%d.", bindAddress, address.port);
      resolve(null);
    });

    return promise;
  }

  async function ensureDown(): Promise<void> {

    if(socket === null) {

      return;
    }

    const current = socket;
    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const { promise, resolve } = Promise.withResolvers<void>();

    // Clear the reference before the asynchronous close so a concurrent ensureUp during teardown rebinds a fresh socket rather than racing the closing one.
    socket = null;

    current.close(() => {

      LOG.info("HDHomeRun LAN discovery is now stopped.");
      resolve();
    });

    return promise;
  }

  return {

    get boundPort(): Nullable<number> {

      return socket ? socket.address().port : null;
    },
    ensureDown,
    ensureUp,
    [Symbol.asyncDispose]: ensureDown
  };
}

/**
 * Handles a single incoming UDP packet. Parses it through the pure protocol codec, dispatches by packet type, and sends the appropriate reply (or drops the
 * packet silently when it cannot or should not be answered). Kept separate from the socket's message listener so the dispatch table reads cleanly.
 * @param socket - The bound UDP socket, used to send replies.
 * @param msg - The raw datagram bytes.
 * @param rinfo - The sender's address info, used both to address the reply and to pick a LAN-reachable BaseURL.
 * @param httpPortProvider - Accessor for the HTTP server's live bound port, used to build the Discover reply's BaseURL. A Discover request is not answered while
 *   it returns null.
 */
function handlePacket(socket: Socket, msg: Buffer, rinfo: { address: string; port: number }, httpPortProvider: () => Nullable<number>): void {

  const parsed = parsePacket(msg);

  if(parsed === null) {

    LOG.debug("hdhr", "UDP responder dropped a malformed or CRC-mismatched packet.", { from: rinfo.address });

    return;
  }

  switch(parsed.type) {

    case "discover": {

      const deviceId = parseDeviceId(CONFIG.hdhr.deviceId);

      /* Answer only a request this device is actually addressed by. A Discover request carries a device-type filter and a device-id filter, each defaulting to the
       * wildcard when the client sends neither, and a reply to a request aimed at another device type or another device would enrol PrismCast in a lineup the
       * client never asked for - a client discovering a specific tuner would see two answers and could bind to the wrong one.
       *
       * The zero fallback in parseDeviceId cannot make a foreign request match here: while the emulation is enabled, the configuration layer replaces a DeviceID
       * that is missing or fails its checksum where the boot loads the file and where a settings save writes it, before the UDP surface comes up, so a request
       * targeting id zero matches no live device.
       */
      if(((parsed.requestedDeviceType !== HDHR_WILDCARD) && (parsed.requestedDeviceType !== HDHR_DEVICE_TYPE_TUNER)) ||
        ((parsed.requestedDeviceId !== HDHR_WILDCARD) && (parsed.requestedDeviceId !== deviceId))) {

        logDispatch("discover-ignored", rinfo, { requestedDeviceId: parsed.requestedDeviceId, requestedDeviceType: parsed.requestedDeviceType });

        break;
      }

      /* Advertise the port the HTTP surface is bound to, and answer nothing while it reports none. The controller brings discovery down before the HTTP surface,
       * so a request that finds no bound port arrived in a teardown window, and a reply advertising no port is worse than silence: a client would enrol a tuner
       * whose BaseURL leads nowhere, where an unanswered request only finds no tuner this time.
       */
      const advertisedPort = httpPortProvider();

      if(advertisedPort === null) {

        logDispatch("discover-unanswered", rinfo, { reason: "no bound HTTP port" });

        break;
      }

      const baseUrl = "http://" + selectLanAddress(rinfo.address) + ":" + String(advertisedPort);
      const reply = buildDiscoverReply({

        baseUrl,
        deviceId,
        deviceType: HDHR_DEVICE_TYPE_TUNER,
        tunerCount: CONFIG.streaming.maxConcurrentStreams
      });

      sendReply(socket, reply, rinfo);
      logDispatch("discover", rinfo, { baseUrl });

      break;
    }

    case "get": {

      const result = resolveGet(parsed.name, { runtimeVersion: getPackageVersion(), tuners: getTunerStates() });
      const reply = (result.kind === "value") ? buildGetReply(parsed.name, result.value) : buildErrorReply(parsed.name, result.error);

      sendReply(socket, reply, rinfo);
      logDispatch("get", rinfo, { kind: result.kind, name: parsed.name });

      break;
    }

    case "set": {

      // PrismCast's emulation model is HTTP-streaming; clients tune by fetching the lineup URL. UDP Set requests are a legacy RTP-streaming control surface we
      // do not implement, but the wire convention is to reply with an explicit error rather than silently drop so the client does not block waiting for ACK.
      // The wire packet type for Set is PACKET_GET_REQUEST (0x0004) - the protocol uses the same code for Get and Set, distinguished by the value TLV.
      const reply = buildErrorReply(parsed.name, "ERROR: write protected");

      sendReply(socket, reply, rinfo);
      logDispatch("set", rinfo, { name: parsed.name });

      break;
    }

    case "unsupported": {

      // Upgrade requests and unknown packet types are dropped silently. Real HDHomeRun firmware does the same for Upgrade traffic addressed to an HDTC-2US
      // (which has no upgrade endpoint); mimicking the behavior avoids surfacing "unsupported" reply spam in client logs.
      logDispatch("unsupported", rinfo, { packetType: parsed.packetType, upgradeRequest: (parsed.packetType === PACKET_UPGRADE_REQUEST) });

      break;
    }
  }
}

/**
 * Sends a pre-built reply packet back to the requester. Wrapped so the send error handling lives in one place; UDP send is fire-and-forget but we still want
 * to surface failures at debug level for diagnostics.
 * @param socket - The bound UDP socket.
 * @param packet - The wire-formatted reply bytes.
 * @param rinfo - The destination address.
 */
function sendReply(socket: Socket, packet: Buffer, rinfo: { address: string; port: number }): void {

  socket.send(packet, rinfo.port, rinfo.address, (error) => {

    if(error) {

      LOG.debug("hdhr", "UDP responder failed to send a reply.", { error: formatError(error), to: rinfo.address });
    }
  });
}

/**
 * Selects the local IPv4 address that is reachable from the requester's subnet. Walks os.networkInterfaces, computes each interface's network address via its
 * netmask, and returns the matching interface's address. Falls back to the first non-loopback IPv4 address when no subnet matches (typical on hosts whose
 * routing crosses a layer-3 boundary). Returns "127.0.0.1" as the last resort - clients reaching us on loopback will use it; clients on the LAN that hit this
 * branch will fail to reach back, but that scenario implies a misconfigured host where LAN advertising would not help anyway.
 *
 * Exposed (and parameterized over network interfaces) primarily for tests; the production call site uses os.networkInterfaces() directly via the default
 * parameter.
 * @param targetAddress - The requester's IPv4 address (from dgram rinfo).
 * @param interfaces - Map of interface name to NetworkInterfaceInfo array (defaults to os.networkInterfaces()).
 * @returns The selected local IPv4 address.
 */
export function selectLanAddress(targetAddress: string, interfaces: NodeJS.Dict<NetworkInterfaceInfo[]> = networkInterfaces()): string {

  const ipv4Interfaces: NetworkInterfaceInfoIPv4[] = [];

  for(const list of Object.values(interfaces)) {

    if(!list) {

      continue;
    }

    for(const iface of list) {

      if((iface.family === "IPv4") && !iface.internal) {

        ipv4Interfaces.push(iface);
      }
    }
  }

  const targetInt = ipv4ToInt(targetAddress);

  if(targetInt !== null) {

    for(const iface of ipv4Interfaces) {

      const maskInt = ipv4ToInt(iface.netmask);
      const ifaceInt = ipv4ToInt(iface.address);

      if((maskInt === null) || (ifaceInt === null)) {

        continue;
      }

      // Subnet match: both addresses agree under the interface's netmask.
      if((targetInt & maskInt) === (ifaceInt & maskInt)) {

        return iface.address;
      }
    }
  }

  // No subnet match. Fall back to the first non-loopback IPv4 address so the BaseURL is at least plausible.
  if(ipv4Interfaces.length > 0) {

    return ipv4Interfaces[0]?.address ?? "127.0.0.1";
  }

  return "127.0.0.1";
}

/**
 * Converts a dotted IPv4 string to a 32-bit unsigned integer. Returns null when the input is malformed (not four octets, octet out of range). Internal to this
 * module so the bounds checking does not leak into callers.
 * @param ip - The IPv4 address.
 * @returns The 32-bit value or null.
 */
function ipv4ToInt(ip: string): Nullable<number> {

  const parts = ip.split(".");

  if(parts.length !== 4) {

    return null;
  }

  let result = 0;

  for(const part of parts) {

    const n = Number(part);

    if(!Number.isInteger(n) || (n < 0) || (n > 255)) {

      return null;
    }

    result = ((result << 8) | n) >>> 0;
  }

  return result;
}

/**
 * Converts the 8-hex-character device id string from CONFIG.hdhr.deviceId into the 32-bit unsigned integer the wire protocol expects. Falls back to zero for
 * invalid input so a hand-edited config does not crash the responder; the correction the boot and a settings save make replaces such an id separately.
 * @param hex - The 8-character hex string from CONFIG.
 * @returns The 32-bit value.
 */
function parseDeviceId(hex: string): number {

  const value = parseInt(hex, 16);

  return Number.isNaN(value) ? 0 : (value >>> 0);
}

/**
 * Logs a dispatch event at debug level. Skipped entirely when the "hdhr" debug category is disabled so the hot path stays branch-light.
 * @param kind - Short label identifying the dispatched packet type.
 * @param rinfo - Sender info.
 * @param extra - Additional structured context.
 */
function logDispatch(kind: string, rinfo: { address: string; port: number }, extra: Record<string, unknown>): void {

  if(!isCategoryEnabled("hdhr")) {

    return;
  }

  LOG.debug("hdhr", "UDP responder dispatched packet.", { from: rinfo.address, kind, ...extra });
}
