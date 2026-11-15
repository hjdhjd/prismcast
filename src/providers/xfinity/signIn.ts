/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * signIn.ts: Xfinity Stream's sign-in record.
 */
import type { SignIn } from "../../types/index.ts";

// The sign-in record of Xfinity Stream, which its tuning module names and the providers' registry lists.
export const xfinitySignIn: SignIn = {

  id: "xfinity",
  name: "Xfinity Stream",

  // The sign-in at login.xfinity.com asks for the user ID on a page of its own, which Chrome does not fill, so PrismCast asks Chrome for the saved login there;
  // Chrome fills the password page that follows.
  route: "askChrome",
  startPage: "https://www.xfinity.com/stream/listings",
  stateKey: "xfinity.com",

  // The password page's Keep me signed in box, named rm, one a person signing in may tick.
  steps: { remember: "input[name=\"rm\"]" },

  // The selector marks the Sign In link in the header of the preview grid the listings page shows a signed-out visitor in place of the guide, which a
  // signed-in page does not render.
  wall: { selectors: ["tv-page-grid-preview div.unauth tv-anchor.sign-in"] }
};
