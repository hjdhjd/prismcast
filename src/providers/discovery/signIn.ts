/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * signIn.ts: Discovery Networks' sign-in record.
 */

import type { SignIn } from "../../types/index.ts";

// The sign-in record of Discovery Networks, which its tuning module names and the providers' registry lists.
export const discoverySignIn: SignIn = {

  domain: "discovery.com",
  id: "discovery",
  name: "Discovery Networks",

  // The page every login of the service opens, the one the site row names as its login page: the TV provider picker itself, which opens signed out with no
  // click.
  startPage: "https://play.discovery.com/auth/providers",

  // The Agree button of the platform's Legal Terms and Privacy prompt, which a profile that has not agreed meets over every page, the picker's tiles among
  // them. A TV Everywhere login of the service clicks it once per try, and the site row's dismissal reads this one definition.
  steps: { agree: "div[role=\"alertdialog\"][data-testid=\"consent-modal-dialog\"] button[data-testid=\"consent-modal-button-0\"]" },

  // The start page is the TV provider picker itself, which a TV Everywhere login of the service waits for where another start page's control is clicked.
  tvProviderLink: { kind: "picker" },

  // The selector marks a schedule rail's link to the TV provider picker, which every signed-out tile carries and a signed-in schedule never shows.
  wall: { selectors: ["section[data-testid^=\"schedule-page-multilevel-\"] a[href*=\"/auth/providers\"]"] }
};
