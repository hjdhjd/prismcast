/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * webUrl.shared.ts: The schemes a web address may carry and the scheme an address names. The server's channel and profile validators, its stream address check
 * and the page's safeUrl read the web's schemes, and the page's typed addresses and the M3U import read the web's schemes and the scheme an address names.
 */
import type { Nullable } from "../types/common.shared.ts";

/**
 * The web's own schemes, the ones a stored address must carry and a typed address is read as carrying, each written as its name alone.
 */
export const WEB_SCHEMES = [ "http", "https" ] as const;

// A scheme an address names: its letters at the address's start, then a colon and two slashes.
const NAMED_SCHEME = /^([a-z][a-z0-9+.-]*):\/\//i;

/**
 * Reads the scheme an address names by its letters, a colon and two slashes at its start, in the form the URL parser reports a protocol: lowercase, with its
 * colon. The two slashes are what tell a scheme from a host followed by a port, which the URL parser reads as a scheme, so a host with a port names none, and
 * neither does an address with a colon and no slashes, mailto: among them. The page's typed addresses read it, so an address that names a scheme keeps it, and
 * the M3U import reads it to tell a stream line by its web scheme in any case.
 * @param address - The address as written.
 * @returns The scheme with its colon, or null when the address names none.
 */
export function namedScheme(address: string): Nullable<string> {

  const scheme = NAMED_SCHEME.exec(address)?.[1];

  return (scheme === undefined) ? null : scheme.toLowerCase() + ":";
}

/**
 * Answers whether a parsed URL's protocol is one of the web's own, http or https. Each reader parses the address itself, because the readers part ways on an address
 * the URL parser refuses: the server's validators refuse it, while the page's safeUrl passes a relative address through to inherit the page's scheme.
 * @param protocol - The URL's protocol as the URL parser reports it, lowercase with its trailing colon.
 * @returns True when the protocol is http: or https:.
 */
export function hasWebScheme(protocol: string): boolean {

  return WEB_SCHEMES.some((scheme) => protocol === (scheme + ":"));
}
