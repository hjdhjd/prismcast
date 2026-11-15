/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * signIn.ts: Fox One's sign-in record.
 */
import type { SignIn } from "../../types/index.ts";

// The sign-in record of Fox One, which its tuning module names and the providers' registry lists.
export const foxSignIn: SignIn = {

  id: "foxone",
  name: "Fox One",
  startPage: "https://www.fox.com/live/channels",
  stateKey: "fox.com",

  // The selector marks the email field of the email-first sign-in form the signed-out guide address redirects to at auth.fox.com, a page a signed-in visitor
  // never reaches.
  wall: { selectors: ["#email-input"] }
};
