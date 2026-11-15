/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * signIn.ts: YouTube TV's sign-in record.
 */
import type { SignIn } from "../../types/index.ts";

// The sign-in record of YouTube TV, which its tuning module names and the providers' registry lists.
export const yttvSignIn: SignIn = {

  id: "yttv",
  name: "YouTube TV",
  startPage: "https://tv.youtube.com/live",
  stateKey: "youtube.com",

  // The selector marks the signed-out welcome page's header SIGN IN link, which a signed-in page does not render.
  wall: { selectors: ["a.lb-button--signin"] }
};
