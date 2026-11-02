/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * loginAlert.ts: The login alert for PrismCast: the enabled services whose login lapsed, rendered on the server for the status stream and the page.
 */
import { escapeHtml, serializeAttrs } from "../../utils/index.ts";
import { getAllServiceTags, isServiceTagEnabled } from "../../config/services.ts";
import { getDomainsNeedingLogin, subscribeToHealth } from "../../config/health.ts";
import { ACTIONS } from "../clientActions.ts";
import type { Nullable } from "../../types/index.ts";
import { emitLoginAlert } from "../../streaming/statusEmitter.ts";
import { generateAlert } from "../components.ts";
import { getProvidersForDomain } from "../../browser/channelSelection.ts";
import { isDeepStrictEqual } from "node:util";

/* The login alert names each service the user needs to log in to again: a provider whose domain the health store reads as needing login, among the services the
 * running service filter enables, since a service the user has turned off serves no channels. One renderer builds the alert's view, the header badge's text, the
 * badge menu's rows and the Overview's lines, and the status stream carries the view whole, in the snapshot a connecting page receives and in the loginAlert
 * event that keeps an open page current, so a client writes the strings in place and composes nothing, as the channel rows take the rows
 * generateChannelRowHtml renders.
 *
 * The view changes only when the domains needing login change, which the health store announces with an event for every such change, or when the running
 * service filter changes, which the service filter's observer announces. The bridge refreshes on the first, and the composition root wires refreshLoginAlert to
 * the second. Every health event refreshes, a tune's success among them, so the refresh sends only a view that differs from the last one it sent.
 */

/**
 * A service the login alert names.
 */
export interface LoginAlertEntry {

  // The name the alert shows: the service's Service Setup name, or the provider's label when the service list has none.
  readonly name: string;

  // The service tag, a provider's slug, which the alert's buttons carry to the login and the dismissal.
  readonly tag: string;
}

/**
 * The login alert as the page shows it: strings the server renders, each empty while the alert names no service. The badge is text with no surrounding
 * whitespace, so the element holding it is empty exactly when the badge is; the menu and the lines are HTML.
 */
export interface LoginAlertView {

  // The header badge's text: the warning sign and the count of services that need login.
  readonly badge: string;

  // The Overview's lines, one warning per service with its Log in and Dismiss buttons.
  readonly lines: string;

  // The badge menu's rows, one per service with its Log in and Dismiss buttons.
  readonly menu: string;
}

// The warning sign the badge and every line open with.
const WARNING_SIGN = "\u26A0";

/* The view the open pages hold, which a refresh compares against. Installing the bridge seeds it with the current render, the view a page that connects receives
 * in its snapshot, so the first refresh after boot sends nothing those pages already hold, and each view a refresh emits replaces it. A connecting page's
 * snapshot renders the view fresh rather than reading this, and a restart starts without it, each page that reconnects taking a fresh snapshot as well. The
 * bridge's unsubscribe leaves it for the next install to seed.
 */
let lastView: Nullable<LoginAlertView> = null;

/**
 * Collects the services the login alert names: every provider on a domain the health store reads as needing login whose service the running filter enables,
 * named by its Service Setup name or, failing that, its label.
 * @returns The services, sorted by name, and empty when no domain needs login.
 */
export function collectLoginAlerts(): LoginAlertEntry[] {

  const domains = getDomainsNeedingLogin();

  // Every health event reaches here, and almost always no domain needs login, so the service list is read only when one does, and then once for the collect.
  if(domains.length === 0) {

    return [];
  }

  const names = new Map(getAllServiceTags().map(({ displayName, tag }): [ string, string ] => [ tag, displayName ]));
  const entries: LoginAlertEntry[] = [];

  for(const domain of domains) {

    for(const provider of getProvidersForDomain(domain)) {

      if(isServiceTagEnabled(provider.slug)) {

        entries.push({ name: names.get(provider.slug) ?? provider.label, tag: provider.slug });
      }
    }
  }

  return entries.sort((left, right) => left.name.localeCompare(right.name));
}

/**
 * Renders a service's Log in and Dismiss buttons, each carrying the service tag its action reads.
 * @param options - The buttons' options.
 * @param options.closesDropdown - Whether the Log in closes the dropdown it sits in, as the badge menu's does, so the login box it opens is not left beneath an
 *   open menu. Dismiss never closes it, so the menu stays open for the next service.
 * @param options.tag - The service tag.
 * @returns The buttons' HTML.
 */
function renderServiceButtons({ closesDropdown, tag }: { closesDropdown: boolean; tag: string }): string {

  const login = serializeAttrs({ "class": "btn btn-primary btn-sm", "data-click-action": ACTIONS.startServiceLogin, "data-click-close-dropdown": closesDropdown,
    "data-service": tag, type: "button" });
  const dismiss = serializeAttrs({ "class": "btn btn-secondary btn-sm", "data-click-action": ACTIONS.dismissServiceLogin, "data-service": tag, type: "button" });

  return "<span class=\"login-alert-actions\"><button" + login + ">Log in</button><button" + dismiss + ">Dismiss</button></span>";
}

/**
 * Renders the login alert's view for the services it names, each string empty when there are none. A service's name is escaped where it enters markup, by
 * generateAlert for a line and here for a menu row.
 * @param entries - The services to name, in the order the alert shows them.
 * @returns The view.
 */
export function renderLoginAlert(entries: readonly LoginAlertEntry[]): LoginAlertView {

  if(entries.length === 0) {

    return { badge: "", lines: "", menu: "" };
  }

  const count = entries.length;
  const badge = WARNING_SIGN + " " + String(count) + ((count === 1) ? " service needs login" : " services need login");

  // Each line is a warning alert whose title names the service and whose body is its buttons, which generateAlert takes as markup rather than escaping.
  const lines = entries.map(({ name, tag }) => generateAlert("warning", WARNING_SIGN + " " + name + " needs you to log in.",
    renderServiceButtons({ closesDropdown: false, tag }), false)).join("");
  const menu = entries.map(({ name, tag }) => "<div class=\"login-alert-row\"><span class=\"login-alert-service\">" + escapeHtml(name) + "</span>" +
    renderServiceButtons({ closesDropdown: true, tag }) + "</div>").join("");

  return { badge, lines, menu };
}

/**
 * Renders the login alert and emits it on the status stream when it differs from the last view, so the open pages hear only a change.
 */
export function refreshLoginAlert(): void {

  const view = renderLoginAlert(collectLoginAlerts());

  if(lastView && isDeepStrictEqual(view, lastView)) {

    return;
  }

  lastView = view;
  emitLoginAlert(view);
}

/**
 * Installs the login alert's bridge: seeds the last view with the current render and refreshes the alert on every health event, each change to a domain's login
 * state among them. Returns the unsubscribe so callers can tear down the subscription if needed (production never does - the bridge lives for the process
 * lifetime).
 * @returns The unsubscribe function from subscribeToHealth.
 */
export function installLoginAlertBridge(): () => void {

  lastView = renderLoginAlert(collectLoginAlerts());

  return subscribeToHealth(() => { refreshLoginAlert(); });
}
