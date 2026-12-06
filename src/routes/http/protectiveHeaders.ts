/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * protectiveHeaders.ts: The protective headers every answer of the web interface carries: its Content-Security-Policy, nosniff and its referrer policy.
 */

import type { NextFunction, Request, Response } from "express";

/* The web interface's pages run only the page's own module files and its own stylesheet, so the policy admits those from the page's own origin and refuses
 * every inline script, handler and style. Markup that reaches a page through a channel's name, a logo's address or anything else a user or a service supplies
 * then has nothing it can run. Images come from anywhere, because service icons and channel logos do. No page may be framed by another, which frame-ancestors
 * states for every browser the page supports, so the older X-Frame-Options is not sent. A stream answer takes none of these headers: a page's policy does a
 * player no good, and the routes a player fetches register ahead of the middleware (src/routes/setup.ts).
 */

/**
 * One directive of the policy: its name and the sources it admits.
 */
export interface PolicyDirective {

  readonly name: string;
  readonly sources: readonly string[];
}

/**
 * The policy's directives, in the order the header writes them, each beside what it admits and why.
 */
export const POLICY_DIRECTIVES: readonly PolicyDirective[] = [

  // Every kind of resource no other directive names - fonts, frames, objects, media and workers - is refused, because no page loads one.
  { name: "default-src", sources: ["'none'"] },

  // The page modules under /static/ and their modulepreload links. The JSON data blocks a page carries are no script a browser runs.
  { name: "script-src", sources: ["'self'"] },

  // The stylesheet a page links. The page's style writes go through the CSSOM, which no policy refuses.
  { name: "style-src", sources: ["'self'"] },

  // The page's own images, the service icons, configured icon addresses and channel logos, which come from any host over http or https and from what a user
  // types, and the stylesheet's data: mask glyphs.
  { name: "img-src", sources: [ "*", "data:" ] },

  // Every fetch and every event stream, each a relative address.
  { name: "connect-src", sources: ["'self'"] },

  // The installable app's manifest, which each page links from the site root.
  { name: "manifest-src", sources: ["'self'"] },

  // A form whose submit navigates, as the debug page's does, posting to the page's own origin.
  { name: "form-action", sources: ["'self'"] },

  // No page carries a base element, so none may set one.
  { name: "base-uri", sources: ["'none'"] },

  // No page may be framed, so no other page can wrap PrismCast and steer a person's clicks.
  { name: "frame-ancestors", sources: ["'none'"] }
];

/**
 * The protective headers and their values, composed once: the policy from its directives; nosniff, so a browser never runs an answer whose declared type is not
 * a script's as one, a JSON answer holding a channel's name among them; and a referrer policy that keeps the instance's address from every icon and logo host
 * while the page's own requests keep theirs. same-origin stands over no-referrer, which would also take the Origin off the page's own posts.
 */
export const PROTECTIVE_HEADERS: Readonly<Record<string, string>> = {

  "Content-Security-Policy": POLICY_DIRECTIVES.map(({ name, sources }) => [ name, ...sources ].join(" ")).join("; "),
  "Referrer-Policy": "same-origin",
  "X-Content-Type-Options": "nosniff"
};

// The headers as the middleware writes them, read once rather than on every answer.
const HEADER_ENTRIES = Object.entries(PROTECTIVE_HEADERS);

/**
 * Writes the protective headers on a response and passes the request on. A route's own write of one of these names follows and wins. Express's own answer to an
 * unmatched route replaces the policy with its stricter default-src 'none' and writes nosniff again, keeping the referrer policy.
 * @param _req - The request.
 * @param res - The response the headers are written on.
 * @param next - Express's next function, which hands the request to the route that answers it.
 */
export function writeProtectiveHeaders(_req: Request, res: Response, next: NextFunction): void {

  for(const [ name, value ] of HEADER_ENTRIES) {

    res.setHeader(name, value);
  }

  next();
}
