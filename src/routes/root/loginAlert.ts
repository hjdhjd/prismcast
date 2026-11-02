/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * loginAlert.ts: The login alert and the login check's pop-ups for PrismCast: the enabled services whose login lapsed, and where each check of a login stands,
 * rendered on the server for the status stream and the page.
 */
import { assertNever, serializeAttrs } from "../../utils/index.ts";
import { emitLoginAlert, emitLoginCheck } from "../../streaming/statusEmitter.ts";
import { getAllServiceTags, isServiceTagEnabled } from "../../config/services.ts";
import { getDomainsNeedingLogin, subscribeToHealth } from "../../config/health.ts";
import { getProviderBySlug, getProvidersForDomain } from "../../browser/channelSelection.ts";
import { ACTIONS } from "../clientActions.ts";
import type { LoginCheck } from "../../browser/precaching.ts";
import type { Nullable } from "../../types/index.ts";
import { isDeepStrictEqual } from "node:util";
import { isGracefulShutdown } from "../../browser/index.ts";
import { serviceDisplaySpan } from "../components.ts";

/* The login alert names each service the user needs to log in to again: a provider whose domain the health store reads as needing login, among the services the
 * running service filter enables, since a service the user has turned off serves no channels. One renderer builds the alert's view, the header badge's text, the
 * badge menu's rows and the Overview's lines, and the status stream carries the view whole, in the snapshot a connecting page receives and in the loginAlert
 * event that keeps an open page current, so a client writes the strings in place and composes nothing, as the channel rows take the rows
 * generateChannelRowHtml renders.
 *
 * The view changes only when the domains needing login change, which the health store announces with an event for every such change, or when the running
 * service filter changes, which the service filter's observer announces. The bridge refreshes on the first, and the composition root wires refreshLoginAlert to
 * the second. Every health event refreshes, a tune's success among them, so the refresh sends only a view that differs from the last one it sent.
 *
 * A login check, the guide read the precache scheduler makes when a login window closes, reaches the page as pop-ups rather than in the alert: Checking when the
 * check starts, and then its result, with one more result alone, later, when the check could not confirm the login and its re-attempt reads the guide again.
 * Only a service's newest check answers: once a newer check of the service is requested, an older one reports nothing more, its result and its re-attempt's
 * alike, so a Checking it left stands until the newer check's own reports follow it. The composition root wires the scheduler's login check observer to
 * reportLoginCheck, so the scheduler stays free of the page and this module renders every login text, naming a service in a pop-up through the same lookup the
 * alert reads. A check's view carries the check's state beside its text, so the page holds a Checking pop-up by the state rather than by how the pop-up looks.
 * The same reports keep the checks in progress, so the snapshot a connecting page receives carries a Checking view for each check still running, and the page
 * drops any Checking it holds for a check that ended while it was away.
 */

/**
 * A service as the login alert and the login check's pop-ups show it: its name, with the domain and icon URL the page draws its icon from.
 */
interface ServiceDisplay {

  // The service's own domain, the one the service list carries for it and the service filter's chips draw its icon from, never the login domain the health
  // store keys a needs-login flag by; absent when the service list carries none, and the page then shows the name alone.
  readonly domain?: string;

  // The icon the service declares, which the page tries before the icons its domain derives; absent when it declares none.
  readonly iconUrl?: string;

  // The name the alert shows: the service's Service Setup name, or the provider's label when the service list has none.
  readonly name: string;
}

/**
 * A service the login alert names.
 */
export interface LoginAlertEntry extends ServiceDisplay {

  // The service tag, a provider's slug, which the alert's buttons carry to the login and the dismissal.
  readonly tag: string;
}

/**
 * The login alert as the page shows it: strings the server renders, each empty while the alert names no service. The badge is text with no surrounding
 * whitespace, so the element holding it is empty exactly when the badge is; the menu and the lines are HTML.
 */
export interface LoginAlertView {

  // The header badge's text: the count of services that need login, in words. The stylesheet draws the badge's dot, so the text carries no sign of its own.
  readonly badge: string;

  // The Overview's lines, one warning per service with its Log in and Dismiss buttons.
  readonly lines: string;

  // The badge menu's rows, one per service with its Log in and Dismiss buttons.
  readonly menu: string;
}

/**
 * A login check as the page shows it: one pop-up's text and kind, the server's render, with the service and the check's state the page reads to hold a Checking
 * pop-up until that service's result replaces it.
 */
export interface LoginCheckView {

  // The pop-up's text.
  readonly message: string;

  // The checked provider's slug, which the page holds a Checking pop-up by.
  readonly service: string;

  // Checking once the check has started, and then the check's verdict.
  readonly state: LoginCheck["state"];

  // The pop-up's kind, which sets how it looks and how long it shows.
  readonly type: "info" | "success" | "warning";
}

// The words an Overview line adds after the service's name. The space keeps the sentence whole for a screen reader, and the row's flex layout sets what the eye sees.
const LINE_WORDS = " <span class=\"login-alert-words\">needs you to log in.</span>";

/* The view the open pages hold, which a refresh compares against. Installing the bridge seeds it with the current render, the view a page that connects receives
 * in its snapshot, so the first refresh after boot sends nothing those pages already hold, and each view a refresh emits replaces it. A connecting page's
 * snapshot renders the view fresh rather than reading this, and a restart starts without it, each page that reconnects taking a fresh snapshot as well. The
 * bridge's unsubscribe leaves it for the next install to seed.
 */
let lastView: Nullable<LoginAlertView> = null;

/* The services whose login checks are in progress, in the order their checks started: a checking report adds its service and the check's verdict removes it.
 * The list is kept from the observer's reports rather than read from the scheduler's queue, because a check leaves that queue as its walk starts, so the queue
 * cannot say a walking check is in progress. It is keyed by service, as the page holds one pop-up per service, so a verdict for a check of the service that
 * never started, answered while another check of the service walks, removes the service as that verdict dismisses the page's pop-up. The shutdown's stop ends
 * every check with no verdict, so the list answers none once the graceful shutdown begins, and a restart starts without it, its first snapshot dropping every
 * Checking a reconnecting page still holds.
 */
const checksInProgress = new Set<string>();

/**
 * Reads how the login alert and the login check's pop-ups show services: a service's Service Setup name, or the provider's label when the service list has
 * none, and the tag itself for a tag no provider carries, with the domain and icon URL the service list carries for the service, the ones the service filter's
 * chips read. The service list is read once, here, because that read scans every channel, and the lookup this returns answers every service its caller asks
 * for from that one read.
 * @returns The lookup, which takes a service tag, a provider's slug, and answers the service as the alert shows it.
 */
function readServiceDisplays(): (tag: string) => ServiceDisplay {

  const byTag = new Map(getAllServiceTags().map(({ displayName, domain, iconUrl, tag }): [ string, ServiceDisplay ] => [ tag, { domain, iconUrl, name: displayName } ]));

  return (tag) => byTag.get(tag) ?? { name: getProviderBySlug(tag)?.label ?? tag };
}

/**
 * Collects the services the login alert names: every provider on a domain the health store reads as needing login whose service the running filter enables,
 * each shown as readServiceDisplays shows it.
 * @returns The services, sorted by name, and empty when no domain needs login.
 */
export function collectLoginAlerts(): LoginAlertEntry[] {

  const domains = getDomainsNeedingLogin();

  // Every health event reaches here, and almost always no domain needs login, so the service list is read only when one does, and then once for the collect.
  if(domains.length === 0) {

    return [];
  }

  const serviceOf = readServiceDisplays();
  const entries: LoginAlertEntry[] = [];

  for(const domain of domains) {

    for(const provider of getProvidersForDomain(domain)) {

      if(isServiceTagEnabled(provider.slug)) {

        // The entry takes the service's own domain from the lookup rather than the login domain this loop walks, which can differ from it, so the alert draws
        // the icon the service filter's chips draw for the service.
        entries.push({ ...serviceOf(provider.slug), tag: provider.slug });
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
 * Renders one service's row. The service enters markup through its small service display span, so the page's service-display pass draws its icon beside its name
 * as it draws the service filter's chips, and the span escapes the name.
 * @param options - The row's options.
 * @param options.closesDropdown - Whether the row's Log in closes the dropdown it sits in.
 * @param options.entry - The service.
 * @param options.words - The markup that follows the service's name.
 * @returns The row's HTML.
 */
function renderServiceRow({ closesDropdown, entry, words }: { closesDropdown: boolean; entry: LoginAlertEntry; words: string }): string {

  const { domain, iconUrl, name, tag } = entry;

  return "<div class=\"login-alert-row\"><span class=\"login-alert-service\">" + serviceDisplaySpan(name, domain, iconUrl, true) + "</span>" + words +
    renderServiceButtons({ closesDropdown, tag }) + "</div>";
}

/**
 * Renders the login alert's view for the services it names, each string empty when there are none.
 * @param entries - The services to name, in the order the alert shows them.
 * @returns The view.
 */
export function renderLoginAlert(entries: readonly LoginAlertEntry[]): LoginAlertView {

  if(entries.length === 0) {

    return { badge: "", lines: "", menu: "" };
  }

  const count = entries.length;
  const badge = String(count) + ((count === 1) ? " service needs login" : " services need login");

  // An Overview line and a menu row are the same row. Only the line states the sentence, because the menu opens under a badge that already says it.
  const lines = entries.map((entry) => renderServiceRow({ closesDropdown: false, entry, words: LINE_WORDS })).join("");
  const menu = entries.map((entry) => renderServiceRow({ closesDropdown: true, entry, words: "" })).join("");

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

/**
 * Renders a login check's pop-up for where the check stands, naming the service as the login alert names it.
 * @param check - The check's service, a provider's slug, and its state.
 * @param serviceOf - The lookup that names the service; defaults to one read of the service list, and a caller rendering several checks hands each the same
 *   read.
 * @returns The view, its state beside the text and kind that state shows.
 */
export function renderLoginCheck({ service, state }: LoginCheck, serviceOf: (tag: string) => ServiceDisplay = readServiceDisplays()): LoginCheckView {

  const { name } = serviceOf(service);

  switch(state) {

    case "checking": {

      return { message: "Checking your " + name + " login...", service, state, type: "info" };
    }

    case "confirmed": {

      return { message: "You're logged in to " + name + ".", service, state, type: "success" };
    }

    case "loggedOut": {

      return { message: name + " still needs you to log in.", service, state, type: "warning" };
    }

    case "unconfirmed": {

      return { message: "PrismCast couldn't confirm your " + name + " login.", service, state, type: "warning" };
    }

    default: {

      return assertNever(state);
    }
  }
}

/**
 * Reports a login check to every open page: keeps the checks in progress, a checking report adding its service and a verdict removing it, then renders the
 * check's view and emits it on the status stream. The composition root sets this as the precache scheduler's login check observer, which hears each check as it
 * starts and as it answers, so these reports are the whole of what the list is kept from, and collectLoginChecks answers it at every connect, with none once a
 * graceful shutdown begins. Unlike the alert's refresh, every report is emitted, since each is news to the page: a check that starts, or a check's result.
 * @param check - The check's service, a provider's slug, and its state.
 */
export function reportLoginCheck(check: LoginCheck): void {

  if(check.state === "checking") {

    checksInProgress.add(check.service);
  } else {

    checksInProgress.delete(check.service);
  }

  emitLoginCheck(renderLoginCheck(check));
}

/**
 * Collects the login checks in progress as the Checking views a connecting page shows, in the order the checks started, each service named as the login alert
 * names it. The shutdown's stop ends every check without a verdict, so once a graceful shutdown begins the collect answers none, and a page connecting before
 * the server closes takes no Checking that nothing would answer.
 * @returns The views, and none during a graceful shutdown or while no check is in progress.
 */
export function collectLoginChecks(): LoginCheckView[] {

  // Almost every connect finds no check in progress, so the service list is read only when one is, and then once for the collect.
  if(isGracefulShutdown() || (checksInProgress.size === 0)) {

    return [];
  }

  const serviceOf = readServiceDisplays();

  return Array.from(checksInProgress, (service) => renderLoginCheck({ service, state: "checking" }, serviceOf));
}
