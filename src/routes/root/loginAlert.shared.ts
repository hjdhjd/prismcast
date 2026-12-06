/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * loginAlert.shared.ts: The login alert's view and a login check's view, which the server renders for the status stream and the page writes into its places,
 * what the Browse window's login card hears of a login check, and the id of the badge's menu.
 */

import type { LoginCheckState } from "../../browser/background/loginCheck/loginCheck.shared.ts";
import type { Markup } from "../../utils/rules/markup.shared.ts";
import type { ToastType } from "../kit/components.shared.ts";

/**
 * The id of the login alert's menu, which the server renders beside the badge with its rows' Log in closing it, and which the page names on the badge while the
 * badge names a service.
 */
export const LOGIN_ALERT_MENU = "login-alert-menu";

/**
 * The login alert as the page shows it: strings the server renders, the alert's each empty while the alert names no service, with how many services it names,
 * and the Services tab's login buttons, which every view carries. The badge is text with no surrounding whitespace, so the element holding it is empty exactly
 * when the badge is; the menu, the lines and the buttons are HTML.
 */
export interface LoginAlertView {

  // The header badge's text: the count of services that need login, in words. The stylesheet draws the badge's dot, so the text carries no sign of its own.
  readonly badge: string;

  // How many services the alert names, each a line of the Overview's Needs attention, which the Overview's status line counts with that list's other rows.
  readonly count: number;

  // The Overview's lines, one warning per service with its buttons: a Log in, and a Dismiss unless a sign-in record's entry carries a stop.
  readonly lines: Markup;

  // The badge menu's rows, one per service with the same buttons as its line.
  readonly menu: Markup;

  // Each service's login button for its Services tab row, keyed by the service's tag, which the page writes into the row's place in place of the one it holds.
  readonly serviceLogins: Readonly<Record<string, Markup>>;
}

/**
 * A login check as the page shows it: one pop-up's text and kind, the server's render, with the service and the check's state the page reads to hold a Checking
 * pop-up until that service's result replaces it.
 */
export interface LoginCheckView {

  // The pop-up's text.
  readonly message: string;

  // The id of the checked service's sign-in record, which the page holds a Checking pop-up by.
  readonly service: string;

  // Checking once the check has started, and then the check's verdict.
  readonly state: LoginCheckState;

  // The pop-up's kind, which sets how it looks and how long it shows. A check's verdict is never an error.
  readonly type: Exclude<ToastType, "error">;
}

/**
 * What the Browse window's login card hears about a login check: each view the check sends, or word that a check whose Checking the page held ended while the
 * page was away, its verdict never reaching the page. The state field tells them apart, so the card's one switch handles every kind.
 */
export type BrowseLoginCardUpdate = LoginCheckView | { readonly service: string; readonly state: "ended" };
