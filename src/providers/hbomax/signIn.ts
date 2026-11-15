/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * signIn.ts: HBO Max's sign-in record.
 */
import type { SignIn } from "../../types/index.ts";

// The sign-in record of HBO Max, which its tuning module names and the providers' registry lists.
export const hboSignIn: SignIn = {

  id: "hbomax",
  name: "HBO Max",

  // Chrome fills the email and the password on the sign-in page at www.hbomax.com/auth/login, inside its shadow roots, with the login it saved for the site.
  route: "chromeFill",
  startPage: "https://play.hbomax.com/channels",
  stateKey: "hbomax.com",

  // HBO Max's logged-out page can cover its Sign In links with its Legal Terms and Privacy prompt, whose Agree button is its only way out.
  steps: { agree: "#modal-test-id-consent-modal button" },

  // The selector marks the signed-out home page's header Sign In link to the sign-in page, which a signed-in page does not render.
  wall: { selectors: ["a[href^=\"https://auth.hbomax.com/login\"]"] }
};
