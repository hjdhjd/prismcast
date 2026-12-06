/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * overviewFacts.ts: The Overview's facts for PrismCast: what the dashboard shows that the status stream's other events do not carry, composed on the server for
 * the status stream and the page.
 */

import { LOG, formatError, getPackageVersion, getVersionInfo, isRunningAsService } from "../../../utils/index.ts";
import type { OverviewFacts, OverviewService, RestartPendingSetting } from "./overviewFacts.shared.ts";
import { getChromeVersionRecord, subscribeToHealth } from "../../../config/services/health/health.ts";
import { getServiceMeta, getServiceOrder } from "../../../config/services/services.ts";
import { CONFIG } from "../../../config/settings/configuration.ts";
import type { LoginAlertEntry } from "../loginAlert.ts";
import type { Nullable } from "../../../types/index.ts";
import { collectLoginAlerts } from "../loginAlert.ts";
import { collectPendingSettings } from "../../config/settings/settings.ts";
import { emitOverviewFacts } from "../../../streaming/statusEmitter.ts";
import { getSettingByPath } from "../../../config/settings/settingsCatalog.ts";
import { getVisibleChannels } from "../../../config/channels/userChannels.ts";
import { hasChannelsParseError } from "../../../config/channels/store/loadedChannels.ts";
import { isDeepStrictEqual } from "node:util";
import { markGetStartedCompleted } from "../../../config/channels/pageState.ts";
import { readGetStartedSteps } from "./overviewFacts.shared.ts";
import { readTuneHistory } from "../../../config/services/health/sourceHealth.ts";

/* The facts take the login alert's shape: one compose, one comparison with the facts the open pages hold, one emit, and the snapshot a connecting page receives
 * carrying a refresh of its own. They change when a write of the configuration file resolves, which the configuration write's observer announces for every
 * write, each write of the service list and a reorder among them; when the health store moves a tune result or a sign-in state, which its event announces; when
 * an automatic login or a TV Everywhere login writes a stop, or a walk of the TV Everywhere login's retries lifts an end, which moves what the login alert names
 * with no health event and which each login's stop observer announces; when a write of channels.json lands, which the channels write's observer announces; when
 * a write of profiles.json lands, which can move the service a custom profile's or a mapped domain's source belongs to and so the channels the playlist lists
 * and the names the services carry, which the profile write's listeners announce; when the update check records a release, which its observer announces; when a
 * launch reads its Chrome's version, a launch that then fails among them, which the browser's version observer announces at the read; and when an upgrade from
 * the page leaves this server owing a restart, which markUpgradeRestartOwed announces. The bridge refreshes on the health event, the upgrade route marks the
 * owed restart, and the composition root wires refreshOverviewFacts to the others. The service list's own observer stays out, because it hears no reorder and
 * runs before the list is committed.
 *
 * The update on offer is the one readUpdateOnOffer answers, which the facts, What's new and Check read alike, so the restart an upgrade leaves owed takes the
 * update off the bar, Needs attention, What's new and Check together, and none of them offers the installed release a second time. readOwedUpgrade answers the
 * upgrade itself with the release it installed, which Check and What's new read and the facts carry to the System card while the restart is owed, and the
 * upgrade route refuses a second upgrade until the restart.
 *
 * Get started reads its steps from the facts through readGetStartedSteps, and the tune results its player and watch steps read age out of the health store, so
 * once every step holds, the refresh that finds them so writes getStartedCompleted, which keeps the card gone for good. Nothing clears the flag.
 */

/**
 * An upgrade from the page that left this server owing a restart.
 */
export interface OwedUpgrade {

  // The release the upgrade installed: the update on offer as the mark landed, or null where none was.
  readonly release: Nullable<string>;
}

/* The facts the open pages hold, which a refresh compares against. Installing the bridge seeds it with the current compose, so the first refresh after boot sends
 * nothing those pages already hold, and the facts each emitting refresh sends replace it. A restart starts without it, each page that reconnects taking a fresh
 * snapshot.
 */
let lastFacts: Nullable<OverviewFacts> = null;

// Whether the write that keeps Get started done is in flight, so the refreshes that run before it lands start no second one.
let keepingGetStartedDone = false;

// The upgrade from the page that left this server owing a restart, or null while none has. It lives in this process alone, so the restart it asks for clears it.
let owedUpgrade: Nullable<OwedUpgrade> = null;

/**
 * Reads the services the running list chooses, in rank order, each by its name and with whether the login alert names it. The login alert names a sign-in
 * record's service by its tag, so a chosen service needs a login exactly while the alert holds an entry under that tag; an entry whose tag no chosen service
 * carries, which only a missing list leaves, stands in the facts' unlistedServicesNeedingLogin, and an entry with no tag is a site's, which names no service.
 * The catalog is read only while a list is chosen, since building the names walks every channel.
 * @param alerts - The entries the login alert names.
 * @returns The chosen services, empty while no list is chosen.
 */
function readChosenServices(alerts: readonly LoginAlertEntry[]): OverviewService[] {

  const order = getServiceOrder();

  if(order.length === 0) {

    return [];
  }

  const meta = getServiceMeta();
  const named = new Set(alerts.flatMap((entry) => ("tag" in entry) ? [entry.tag] : []));

  return order.map((tag) => ({ name: meta.get(tag)?.displayName ?? tag, needsLogin: named.has(tag), tag }));
}

/**
 * Composes the Overview's facts from the stores each one lives in.
 * @returns The facts.
 */
function composeOverviewFacts(): OverviewFacts {

  // The login alert is collected once, whatever service list is chosen, which returns at once while nothing needs a login. A record's entry carries a domain
  // too, so a site is the entry with no tag, and a service no chosen service stands for is the entry whose tag none carries, which every tagged entry is while
  // no list is saved.
  const alerts = collectLoginAlerts();
  const services = readChosenServices(alerts);
  const chosenTags = new Set(services.map(({ tag }) => tag));
  const setupCompleted = CONFIG.channels.setupCompleted;
  const sitesNeedingLogin = alerts.flatMap((entry) => ("tag" in entry) ? [] : [entry.name]);
  const tunes = readTuneHistory();
  const unlistedServicesNeedingLogin = alerts.flatMap((entry) => (("tag" in entry) && !chosenTags.has(entry.tag)) ? [entry.name] : []);
  const steps = readGetStartedSteps({ services, setupCompleted, sitesNeedingLogin, tunes, unlistedServicesNeedingLogin });
  const version = getPackageVersion();
  const restartPending = Array.from(collectPendingSettings().values()).filter(({ kind }) => kind === "restart")
    .map(({ path }): RestartPendingSetting => ({ label: getSettingByPath(path)?.label ?? path, path }));

  return {

    channels: getVisibleChannels().length,
    channelsFileError: hasChannelsParseError(),
    chrome: getChromeVersionRecord(),
    getStartedDone: CONFIG.channels.getStartedCompleted || Object.values(steps).every((held) => held),
    hdhrPort: CONFIG.hdhr.enabled ? CONFIG.hdhr.port : null,
    restartPending,
    runsAsService: isRunningAsService(),
    services,
    setupCompleted,
    sitesNeedingLogin,
    tunes,
    unlistedServicesNeedingLogin,
    update: readUpdateOnOffer(),
    upgradeRestartOwed: owedUpgrade !== null,
    version
  };
}

/**
 * Writes getStartedCompleted once, however many refreshes find every step holding before the write lands. A write that rejects is logged and leaves the flag
 * for the next refresh to write.
 */
async function keepGetStartedDone(): Promise<void> {

  if(keepingGetStartedDone) {

    return;
  }

  keepingGetStartedDone = true;

  try {

    await markGetStartedCompleted();
  } catch(error) {

    LOG.warn("PrismCast could not record that Get started is done (%s), so it tries again at the next change.", formatError(error));
  } finally {

    keepingGetStartedDone = false;
  }
}

/**
 * Composes the Overview's facts and emits them on the status stream when they differ from the last facts, so the open pages hear only a change. A compose that
 * finds every Get started step holding while the flag stands false writes the flag.
 * @returns The facts composed, which the last facts match once the refresh returns.
 */
export function refreshOverviewFacts(): OverviewFacts {

  const facts = composeOverviewFacts();

  if(facts.getStartedDone && !CONFIG.channels.getStartedCompleted) {

    void keepGetStartedDone();
  }

  if(lastFacts && isDeepStrictEqual(facts, lastFacts)) {

    return facts;
  }

  lastFacts = facts;
  emitOverviewFacts(facts);

  return facts;
}

/**
 * Installs the facts' bridge: seeds the last facts with the current compose and refreshes the facts on every health event. Returns the unsubscribe so callers
 * can tear down the subscription if needed (production never does - the bridge lives for the process lifetime).
 * @returns The unsubscribe function from subscribeToHealth.
 */
export function installOverviewFactsBridge(): () => void {

  lastFacts = composeOverviewFacts();

  return subscribeToHealth(() => { refreshOverviewFacts(); });
}

/**
 * Reads the update on offer: the newer release the update check found, while no upgrade from the page has left this server owing a restart. An owed restart
 * means that release is installed, so the update leaves the offer until the restart runs it, and readOwedUpgrade names it as the release installed.
 * @returns The newer release, or null while none is on offer.
 */
export function readUpdateOnOffer(): Nullable<string> {

  const versionInfo = getVersionInfo(getPackageVersion());

  return (versionInfo.updateAvailable && (owedUpgrade === null)) ? versionInfo.latestVersion : null;
}

/**
 * Reads the upgrade from the page that left this server owing a restart, which Check and What's new name and over which the upgrade route refuses a second
 * upgrade until the restart.
 * @returns The upgrade, or null while no restart is owed.
 */
export function readOwedUpgrade(): Nullable<OwedUpgrade> {

  return owedUpgrade;
}

/**
 * Marks this server as owing a restart, which an upgrade from the page that cannot restart PrismCast by itself leaves, keeping the update on offer as the mark
 * lands as the release that upgrade installed, and tells the open pages through the facts. A mark already standing keeps the release it holds.
 */
export function markUpgradeRestartOwed(): void {

  owedUpgrade ??= { release: readUpdateOnOffer() };
  refreshOverviewFacts();
}
