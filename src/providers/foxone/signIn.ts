/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * signIn.ts: Fox One's sign-in record.
 */

import type { SignIn } from "../../types/index.ts";

// The sign-in record of Fox One, which its tuning module names and the providers' registry lists.
export const foxSignIn: SignIn = {

  domain: "fox.com",
  id: "foxone",
  name: "Fox One",

  // The page every login of the service opens, a person's and an automatic login's attempt alike, the one the site row names as its login page: the home
  // page, whose authentication options differ from its player page's.
  startPage: "https://www.fox.com",

  // The home page's control that opens its TV provider picker, which a TV Everywhere login of Fox One clicks.
  tvProviderLink: { kind: "control", text: "TV Provider" },

  // The selector marks the email field of the email-first sign-in form the signed-out guide address redirects to at auth.fox.com, a page a signed-in visitor
  // never reaches.
  wall: { selectors: ["#email-input"] }
};
