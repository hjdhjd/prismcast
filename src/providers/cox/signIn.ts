/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * signIn.ts: Cox Contour TV's sign-in record.
 */
import type { SignIn } from "../../types/index.ts";

// The sign-in record of Cox Contour TV, which its tuning module names and the providers' registry lists.
export const coxSignIn: SignIn = {

  id: "cox",
  name: "Cox Contour TV",

  // Chrome fills the user ID and the password on the sign-in page at login.cox.com with the login it saved for the site.
  route: "chromeFill",
  startPage: "https://watchtv.cox.com/listings",
  stateKey: "cox.com",

  // The selector marks the password field of the sign-in form the signed-out guide address redirects to at login.cox.com, a page a signed-in visitor never
  // reaches.
  wall: { selectors: ["#okta-signin-password"] }
};
