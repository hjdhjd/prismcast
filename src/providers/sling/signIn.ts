/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * signIn.ts: Sling TV's sign-in record.
 */
import type { SignIn } from "../../types/index.ts";

// The sign-in record of Sling TV, which its tuning module names and the providers' registry lists.
export const slingSignIn: SignIn = {

  id: "sling",
  name: "Sling TV",

  // Chrome fills the email and the password on Sling TV's sign-in page at the form's first read, the form asking for them together (measured 2026-11-12).
  route: "chromeFill",

  // The generic profile icon Sling TV's guide and home pages show only while it is signed out, absent from its signed-in pages, which its account controls
  // confirm (measured 2026-11-12).
  signedOutMarkers: ["div.icon-style.profile"],

  // The page every login of the service opens, a person's and an automatic login's attempt alike, the one the site row names as its login page.
  startPage: "https://www.sling.com/sign-in",
  stateKey: "sling.com"
};
