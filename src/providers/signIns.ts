/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * signIns.ts: The sign-in records of every service with no provider folder of its own.
 */
import type { SignIn } from "../types/index.ts";

/* The sign-in records whose service has no folder of its own under providers/, each a row of declarations with no tuning module beside it. The providers'
 * registry lists them after the folders' records, so a caller asking it for a record by id or by state key is answered whichever shape declares the record.
 */
export const SIGN_IN_ROWS: readonly SignIn[] = [

  // Disney+ asks for the email and the password on pages of their own, which Chrome does not fill, so PrismCast asks Chrome for the saved login on each, and
  // between them it offers an emailed link first, so the walk takes its choice of the password (measured 2026-11-02). It declares no close: its sign-in page
  // raises no dialog (measured 2026-11-12), and its bundle advertisement shows on its signed-out home page (measured 2026-11-02).
  { id: "disneyplus", name: "Disney+", route: "askChrome", startPage: "https://www.disneyplus.com/identity/login", stateKey: "disneyplus.com",
    steps: { choice: "[data-testid=\"passwordless-login-with-pwd-btn\"]" } },

  // Chrome fills the email and the password on Paramount+'s sign-in page with the login it saved for the site, and its sign-in shows no other step
  // (measured 2026-11-02). The marker is Paramount+'s sign-out link, read in the document though not shown on its signed-in /live-tv/ and /home/ pages, and
  // absent from its signed-out home, live TV and stream pages, while its header's account element marks nothing, since a signed-out stream page shows it
  // too (measured 2026-11-12).
  { id: "paramountplus", name: "Paramount+", route: "chromeFill", signedInMarkers: ["a.js-user-logout"],
    startPage: "https://www.paramountplus.com/account/signin/", stateKey: "paramountplus.com" }
];
