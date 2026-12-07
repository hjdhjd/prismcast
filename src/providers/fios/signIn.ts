/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * signIn.ts: Fios TV's sign-in record, with the session renewal its short-lived sign-in needs.
 */

import type { Nullable, SignIn } from "../../types/index.ts";

// The site's home page, which every login of the service opens, and the session renewal as well. The renewal opens it because it is on the origin whose local
// storage holds the session, and its load runs the site's bootup, the step that renews a token inside the renewal window.
const FIOS_HOME_URL = "https://tv.verizon.com/watch/home/";

/* The session renewal's timings. The lead opens the renewal page inside the site's six-minute renewal window, where a load renews at once, and early enough
 * that a hold which runs out still leaves room before the expiry for further tries. The hold, counted from the document's load, gives a site that is slow to
 * renew time well past the renewal a load of the home page was measured making within about twenty-five seconds of its start.
 */
const FIOS_RENEWAL_LEAD_MS = 330000;
const FIOS_RENEWAL_HOLD_MS = 75000;

/**
 * In-page reader of the stored session expiry, the expiry reader the session renewal declares. The site counts as signed in exactly when the tokens it keeps in
 * local storage carry an access token, and it writes the token's expiry as a local-time string in moment's "MM/DD/YYYY h:mm:ss a" form, its meridiem in lowercase.
 * Tokens that are missing, that do not parse, or that carry no access token read as no session, the site's own signed-out reading. An access token whose expiry
 * is not in that form throws instead, because a session is held and a format this reader does not know is a fault to retry rather than a sign-out. The expiry is
 * built from its components in the page's own zone, the zone the site wrote it in, rather than through the engine's implementation-defined parse of the string.
 *
 * This function crosses the page.evaluate boundary by source serialization, so it is self-contained: it references only the page's window global. Exported so unit
 * tests can run it against a stub window.
 * @returns The stored expiry in epoch milliseconds, or null when the page holds no session.
 * @throws Error when an access token is held but its expiry cannot be read.
 */
export function readFiosSessionExpiry(): Nullable<number> {

  const stored = window.localStorage.getItem("ls.tokens");

  if(stored === null) {

    return null;
  }

  let tokens: unknown;

  try {

    tokens = JSON.parse(stored);
  } catch {

    return null;
  }

  const session = ((typeof tokens === "object") && (tokens !== null)) ? tokens as { accessToken?: unknown; tokenExpiry?: unknown } : {};

  if(!session.accessToken) {

    return null;
  }

  const parts = (typeof session.tokenExpiry === "string") ? /^(\d{2})\/(\d{2})\/(\d{4}) (\d{1,2}):(\d{2}):(\d{2}) ([ap]m)$/i.exec(session.tokenExpiry) : null;

  if(!parts) {

    throw new Error("The Fios TV session's stored expiry " + JSON.stringify(session.tokenExpiry ?? null) + " is not in the form the site writes.");
  }

  const [ , month, day, year, hour, minute, second, meridiem ] = parts;
  const hourOfDay = (Number(hour) % 12) + ((meridiem?.toLowerCase() === "pm") ? 12 : 0);

  return new Date(Number(year), Number(month) - 1, Number(day), hourOfDay, Number(minute), Number(second)).getTime();
}

// The sign-in record of Fios TV, which its tuning module names and the providers' registry lists.
export const fiosSignIn: SignIn = {

  domain: "verizon.com",
  id: "fios",
  name: "Fios TV",

  // The site renews its short-lived sign-in token only from an open page of its own, so session renewal opens the home page shortly before the stored expiry
  // and holds it until the expiry moves forward.
  renewal: { holdMs: FIOS_RENEWAL_HOLD_MS, leadMs: FIOS_RENEWAL_LEAD_MS, readExpiry: readFiosSessionExpiry, url: FIOS_HOME_URL },

  // The page every login of the service opens, a person's and an automatic login's attempt alike, the one the site row names as its login page.
  startPage: FIOS_HOME_URL,

  // The selector marks the signed-out site's header Sign In button, which a signed-in page does not carry.
  wall: { hosts: ["secure.verizon.com"], selectors: ["#signInDiv .signInButton"] }
};
