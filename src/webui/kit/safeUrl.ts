/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * safeUrl.ts: The page's check of a URL's scheme before the URL is written into an attribute that loads or follows it, and the scheme a typed address is read
 * with: any scheme the address names, which the server refuses unless it is the web's, and https otherwise.
 */
import { hasWebScheme, namedScheme } from "../../utils/webUrl.shared.ts";

/* Scheme safety and attribute encoding are independent concerns, so each is a primitive of its own: safeUrl decides whether a URL's scheme is allowed, and the
 * shared escapeHtml encodes the result for the attribute, composed as escapeHtml(safeUrl(url)). The allowed schemes are the shared hasWebScheme's, which the
 * server's channel and profile validators also read when they refuse a stored address. This check still runs here, because the server never renders these values
 * into an attribute that loads or follows a URL: it writes inert data-* attributes, escaped at that boundary, which the page later reads and turns into a real img
 * src, so the page is the one place a URL is rendered.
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

/**
 * Gives a typed address the https scheme unless it names a scheme of its own, so an address typed as its bare host, or a profile's domain, names the site it
 * would open. An address naming any scheme, in any case, keeps it as typed, so the server refuses one other than the web's with its own sentence rather than
 * reading it as an https address, and a host followed by a port, which names no scheme, gains https as a bare host does. An empty address stays empty, so a
 * field left blank reads as nothing rather than as a scheme alone.
 * @param address - The address as typed.
 * @returns The address as typed when it names a scheme or is empty, and the address opening with https otherwise.
 */
export function withScheme(address: string): string {

  return (address && (namedScheme(address) === null)) ? "https://" + address : address;
}
