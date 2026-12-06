/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * collation.shared.ts: The one English collation, which the server and the page order names by wherever the two must agree.
 */

/**
 * The one English collation, which an order the server renders and the page then places rows into compares through. It is named rather than read from the
 * host's locale or the browser's language, so the server's render and the page's rows order every letter alike whatever locale each runs under, and a host or
 * a browser whose language orders an alphabet of its own lists names in English order. It is made once, because a collator costs far more to make than a
 * comparison through it.
 */
export const ENGLISH_COLLATION = new Intl.Collator("en");
