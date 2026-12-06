/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * webUrl.shared.ts: The schemes a web address may carry, the scheme an address names, and the check of an address's scheme before it is written into an
 * attribute that loads it. The server's channel and profile validators and its stream address check read the web's schemes, the page's typed addresses and
 * the M3U import read the web's schemes and the scheme an address names, and the check is read by the channel display, the name cell the server's channel rows
 * and the page's late logos draw, the page's service icons and the page's channel table, which compares a late logo's address with the one a cell shows.
 */

import type { Nullable } from "../../types/common.shared.ts";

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
 * the URL parser refuses: the server's validators refuse it, while safeUrl passes a relative address through to inherit the page's scheme.
 * @param protocol - The URL's protocol as the URL parser reports it, lowercase with its trailing colon.
 * @returns True when the protocol is http: or https:.
 */
export function hasWebScheme(protocol: string): boolean {

  return WEB_SCHEMES.some((scheme) => protocol === (scheme + ":"));
}

/* Scheme safety and attribute encoding are independent concerns, so each is a primitive of its own: safeUrl decides whether a URL's scheme is allowed, and the
 * shared escapeHtml encodes the result for the attribute, composed as escapeHtml(safeUrl(url)). The allowed schemes are hasWebScheme's, which the server's
 * channel and profile validators also read when they refuse a stored address. A logo's address can reach a drawing unvetted for its scheme, a channel's own
 * Logo URL field or the logo Channels DVR gives its station, so the server's channel row and the page's renderers each vet an address through this check
 * before writing it into an attribute that loads it.
 */

/**
 * Returns the URL unchanged when its scheme is safe for an attribute that loads or follows it, or the empty string when it is dangerous. An absolute URL is
 * permitted only with the http or https scheme, and a relative or protocol-relative URL carries no scheme of its own, inheriting the page's, and passes through.
 * Everything else, javascript:, data:, vbscript:, file:, blob: and the like, collapses to the empty string so the attribute renders inert: an empty src fires the
 * image's error fallback rather than running or loading anything. The platform's URL parser reads the scheme rather than a hand-written pattern, because it
 * normalizes the tricks that hide a scheme (mixed case, embedded tabs and newlines, leading control characters) as the specification states, and a relative URL
 * fails to parse for want of a base, which is exactly the sign that it carries no scheme to vet. The caller still escapes the result for the attribute, since this
 * function owns the scheme alone.
 * @param value - The URL to vet.
 * @returns The URL when its scheme is http or https or it is relative, and the empty string otherwise.
 */
export function safeUrl(value: string): string {

  const protocol = URL.parse(value)?.protocol;

  if(protocol === undefined) {

    return value;
  }

  return hasWebScheme(protocol) ? value : "";
}
