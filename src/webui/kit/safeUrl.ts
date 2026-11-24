/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * safeUrl.ts: The page's check of a URL's scheme before the URL is written into an attribute that loads or follows it.
 */

/* Scheme safety and attribute encoding are independent concerns, so each is a primitive of its own: safeUrl decides whether a URL's scheme is allowed, and the
 * shared escapeHtml encodes the result for the attribute, composed as escapeHtml(safeUrl(url)). The rule has no server twin, because the server never
 * renders these values into an attribute that loads or follows a URL: it writes inert data-* attributes, escaped at that boundary, which the page later reads and
 * turns into a real img src, so the page is the one place a URL is rendered.
 */

/**
 * Returns the URL unchanged when its scheme is safe for an attribute that loads or follows it, or the empty string when it is dangerous. An absolute URL is
 * permitted only with the http or https scheme, and a relative or protocol-relative URL carries no scheme of its own, inheriting the page's, and passes through.
 * Everything else, javascript:, data:, vbscript:, file:, blob: and the like, collapses to the empty string so the attribute renders inert: an empty src fires the
 * image's error fallback rather than running or loading anything. The platform's URL parser reads the scheme rather than a hand-written pattern, because it
 * normalizes the tricks that hide a scheme (mixed case, embedded tabs and newlines, leading control characters) as the specification states, and a relative URL
 * throws for want of a base, which is exactly the sign that it carries no scheme to vet. The caller still escapes the result for the attribute, since this function
 * owns the scheme alone.
 * @param value - The URL to vet.
 * @returns The URL when its scheme is http or https or it is relative, and the empty string otherwise.
 */
export function safeUrl(value: string): string {

  try {

    const protocol = new URL(value).protocol;

    return ((protocol === "http:") || (protocol === "https:")) ? value : "";
  } catch {

    return value;
  }
}
