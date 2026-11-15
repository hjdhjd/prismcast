/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * signIn.ts: Spectrum TV's sign-in record.
 */
import type { SignIn } from "../../types/index.ts";

// The sign-in record of Spectrum TV, which its tuning module names and the providers' registry lists.
export const spectrumSignIn: SignIn = {

  id: "spectrum",
  name: "Spectrum TV",
  startPage: "https://watch.spectrum.net/guide",
  stateKey: "spectrum.net",

  // The selector marks the password field of the sign-in form the signed-out guide address redirects to at id.spectrum.net, a page a signed-in visitor never
  // reaches.
  wall: { selectors: ["#cc-user-password"] }
};
