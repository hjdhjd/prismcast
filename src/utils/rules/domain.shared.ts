/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * domain.shared.ts: The concise domain an address or a hostname reduces to, which the server's lookups, labels and health records and the page's status display
 * and add form read.
 */

/* A hostname that is a dotted-quad IPv4 address: four labels, each an octet from 0 to 255 written with no leading zero, the form the URL parser gives a special
 * scheme's host and the one node:net's isIP reads as an address. A label with a leading zero or past 255 names no address, so a host such as "010.1.1.1" or
 * "999.1.1.1", which a non-special scheme's address keeps as written, is shortened as any other hostname is.
 */
const IPV4_ADDRESS = /^(?:25[0-5]|2[0-4][0-9]|1[0-9][0-9]|[1-9]?[0-9])(?:\.(?:25[0-5]|2[0-4][0-9]|1[0-9][0-9]|[1-9]?[0-9])){3}$/;

/**
 * Extracts a concise domain from a URL by keeping only the last two portions of the hostname (e.g., "watch.foodnetwork.com" becomes "foodnetwork.com",
 * "www.hulu.com" becomes "hulu.com"). An IP-literal host is returned whole, because an address has no registrable domain to shorten. Used as a standard domain key
 * for DOMAIN_CONFIG lookups and as a display fallback when no service name is configured. The rule once the hostname is parsed is domainOfHostname's.
 * @param url - The URL to extract the domain from.
 * @returns The concise domain, or the original URL if parsing fails.
 */
export function extractDomain(url: string): string {

  const parsed = URL.parse(url);

  return parsed ? domainOfHostname(parsed.hostname) : url;
}

/**
 * Reduces a parsed hostname to its concise domain, the rule extractDomain applies once it has parsed a URL: an IP-literal host whole, and any other host its last
 * two portions, a hostname of two portions or fewer as it stands. A caller that has already parsed an address for its hostname reads the domain here, so the
 * address is parsed once. The hostname is one as URL.hostname answers it, which brackets an IPv6 literal: a bracketed literal holds no dot, so the portion count
 * returns it whole, and only the dotted-quad form needs the address test.
 * @param hostname - The hostname, as URL.hostname reads it (e.g., "watch.foodnetwork.com", "10.0.1.50", "[2001:db8::1]").
 * @returns The concise domain.
 */
export function domainOfHostname(hostname: string): string {

  if(IPV4_ADDRESS.test(hostname)) {

    return hostname;
  }

  const parts = hostname.split(".");

  // Keep only the last two parts (e.g., "foodnetwork.com"). For single-part hostnames (e.g., "localhost"), return as-is.
  if(parts.length > 2) {

    return parts.slice(-2).join(".");
  }

  return hostname;
}
