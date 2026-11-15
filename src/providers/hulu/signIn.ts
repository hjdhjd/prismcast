/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * signIn.ts: Hulu's sign-in record.
 */
import type { SignIn } from "../../types/index.ts";

// The sign-in record of Hulu, which its tuning module names and the providers' registry lists.
export const huluSignIn: SignIn = {

  id: "hulu",
  name: "Hulu",

  // The login at auth.hulu.com asks for the email and the password on pages of their own, which Chrome does not fill, so PrismCast asks Chrome for the saved
  // login on each.
  route: "askChrome",
  startPage: "https://www.hulu.com/live",
  stateKey: "hulu.com",

  // The selector marks the signed-out welcome page's header LOG IN link, which a signed-in page does not render. The ask page is the login's emailed-code step,
  // which can follow the password and only a person can answer.
  wall: { askPages: [{ ask: "oneTimeCode", page: "auth.hulu.com/web/login/enter-passcode" }], selectors: ["a.navigation__logged-out-button"] }
};
