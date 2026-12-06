/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * overviewFacts.shared.ts: The Overview's facts, what the dashboard shows that the status stream's other events do not carry, which the server composes for the
 * status stream and the page reads, and the rule its Get started steps tick by.
 */

import type { ChromeVersionRecord } from "../../../config/services/health/health.shared.ts";
import type { Nullable } from "../../../types/common.shared.ts";

/**
 * A service the running list chooses, as the Overview names it.
 */
export interface OverviewService {

  // The service's name, as Service Setup names it.
  readonly name: string;

  // Whether the login alert names the service by its tag, which it does while the service's sign-in record needs a person to log in. A site the alert names
  // stands in the facts' sitesNeedingLogin instead.
  readonly needsLogin: boolean;

  // The service's tag.
  readonly tag: string;
}

/**
 * A saved setting the running server holds back for a restart, as the Overview names it.
 */
export interface RestartPendingSetting {

  // The setting's label, as Settings shows it.
  readonly label: string;

  // The setting's dot-separated path.
  readonly path: string;
}

/**
 * The Overview's facts: what the dashboard shows that the stream, system and login alert events do not carry. The server composes them whole and sends them in
 * the snapshot a connecting page receives and in the overviewFacts event that keeps an open page current, sending only facts that differ from the last it sent.
 */
export interface OverviewFacts {

  // How many channels the playlist lists: every enabled channel the running service list makes available.
  readonly channels: number;

  // Whether the channels file failed to parse at the boot with no write replacing it since, so the channels it holds are not loaded.
  readonly channelsFileError: boolean;

  // The version of Chrome the last launch reported, with the last upgrade a launch saw, kept across restarts, or null until a launch has reported one.
  readonly chrome: Nullable<ChromeVersionRecord>;

  // Whether Get started is done: every one of its steps holds, or all of them have held once, which the server keeps from then on.
  readonly getStartedDone: boolean;

  // The port Plex reaches the HDHomeRun emulation at while the emulation is on, or null while it is off, which Connect a player's Plex entry reads.
  readonly hdhrPort: Nullable<number>;

  // The saved settings the running server holds back for a restart, in the order Settings lists them.
  readonly restartPending: readonly RestartPendingSetting[];

  // Whether PrismCast runs as a service, which starts it again once it exits, so a restart needs no person.
  readonly runsAsService: boolean;

  // The services the running list chooses, in rank order, and empty while no list is chosen, which shows every service.
  readonly services: readonly OverviewService[];

  // Whether the first-run Service Setup was completed or skipped.
  readonly setupCompleted: boolean;

  // The name of each site the login alert names, in the alert's order: a site no sign-in record holds that needs a person to log in, which no chosen service
  // stands for, whatever service list is chosen.
  readonly sitesNeedingLogin: readonly string[];

  // Whether any tune was made and whether any played, as the tune results the health store keeps read them, so each lapses as those results do.
  readonly tunes: { readonly made: boolean; readonly played: boolean };

  // The name of each service the login alert names by a tag no chosen service carries, in the alert's order. Only a missing service list leaves one, since the
  // alert then names every service that needs a login while none is chosen, and with a list saved it names the list's services alone.
  readonly unlistedServicesNeedingLogin: readonly string[];

  // The update on offer: the newer release the update check found, or null while none is available and while an upgrade from the page leaves a restart owed.
  readonly update: Nullable<string>;

  // Whether an upgrade from the page installed a release this server cannot restart into by itself, so a person owes it a restart. The running server holds it,
  // so the restart that runs the new release clears it.
  readonly upgradeRestartOwed: boolean;

  // The version PrismCast runs, which the System card names and an available update is set against.
  readonly version: string;
}

/**
 * Where each of Get started's steps stands.
 */
export interface GetStartedSteps {

  // Logging in to them, which holds once services are chosen, none of them needs a login and the login alert names no other service and no site.
  readonly login: boolean;

  // Adding PrismCast to a player, which holds once any tune was made.
  readonly player: boolean;

  // Choosing services, which holds once a service list is saved or the first-run setup is completed.
  readonly services: boolean;

  // Watching a channel, which holds once any tune played.
  readonly watch: boolean;
}

/**
 * Reads where each of Get started's steps stands from the facts, the one statement of the rule the server keeps Get started done by and the page ticks each
 * step by. The login step holds only while the services step does, because a fresh install has chosen nothing, so no chosen service needs a login yet nothing is
 * logged in, and only while the login alert names no service a missing list leaves unchosen and no site, so Get started is never kept done while the alert asks
 * for a login.
 * @param facts - The facts the steps read.
 * @returns Where each step stands.
 */
export function readGetStartedSteps(facts: Pick<OverviewFacts, "services" | "setupCompleted" | "sitesNeedingLogin" | "tunes" |
  "unlistedServicesNeedingLogin">): GetStartedSteps {

  const { services, setupCompleted, sitesNeedingLogin, tunes, unlistedServicesNeedingLogin } = facts;
  const chosen = (services.length > 0) || setupCompleted;

  return {

    login: chosen && !services.some((service) => service.needsLogin) && (sitesNeedingLogin.length === 0) && (unlistedServicesNeedingLogin.length === 0),
    player: tunes.made,
    services: chosen,
    watch: tunes.played
  };
}
