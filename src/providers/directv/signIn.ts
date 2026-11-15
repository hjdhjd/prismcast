/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * signIn.ts: DirecTV Stream's sign-in record.
 */
import type { SignIn } from "../../types/index.ts";

// The sign-in record of DirecTV Stream, which its tuning module names and the providers' registry lists.
export const directvSignIn: SignIn = {

  id: "directv",
  name: "DirecTV Stream",

  // The sign-in at identity.directv.com asks for the email and the password on pages of their own, which Chrome does not fill, so PrismCast asks Chrome for
  // the saved login on each.
  route: "askChrome",

  // The page every login of the service opens, a person's and an automatic login's attempt alike, the one the site row names as its login page.
  startPage: "https://stream.directv.com",
  stateKey: "directv.com",

  // The selector marks the email field of the email-first sign-in form the signed-out guide address redirects to at identity.directv.com, a page a signed-in
  // visitor never reaches.
  wall: { selectors: ["input[type=\"email\"][autocomplete=\"username\"]"] }
};
