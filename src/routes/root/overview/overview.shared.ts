/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * overview.shared.ts: The Overview's cards that follow the status stream, which the server renders into the page and the page renders again from each event
 * through the same builders: the status line, Get started, the rows of Needs attention beside the login alert's lines, the Streams count, the System card and
 * Connect a player's Plex entry, with the places the page writes each into, the figures' places and their words, Connect a player's entries with the addresses
 * they copy, and the Streams card's empty row. The bar's parts that read the same status and facts are built here too: the one reading of Chrome's state, the
 * health panel's line and the chips the facts raise.
 */

import { ACTIONS, PREVENT_DEFAULT_ATTRIBUTES, actionAttribute } from "../../kit/clientActions.shared.ts";
import { CHANNELS_SUBTAB_GROUP, CONFIG_SUBTAB_GROUP, addressOf, helpAddress, subtabAddressOf } from "../tabGroups.shared.ts";
import type { GetStartedSteps, OverviewFacts, OverviewService } from "./overviewFacts.shared.ts";
import type { RenderedSystemStatus, StreamHealthStatus } from "../../../streaming/statusEmitter.shared.ts";
import { agreeing, plural } from "../../../utils/rules/words.shared.ts";
import { escapeHtml, html, joinMarkup } from "../../../utils/rules/markup.shared.ts";
import type { MainTabId } from "../tabGroups.shared.ts";
import type { Markup } from "../../../utils/rules/markup.shared.ts";
import type { Nullable } from "../../../types/common.shared.ts";
import { generateStatusDot } from "../../kit/components.shared.ts";
import { readGetStartedSteps } from "./overviewFacts.shared.ts";

/* The server renders every card here into the Overview it serves, from the facts, the login alert's view and the system status a connecting page's snapshot
 * carries, so the page reads right before its status stream opens and reads right when its scripts do not run. The page renders the same cards again from each
 * event that moves what they read, writing each into the place named below, so no card is written twice. A card says what it reads in words and acts through the
 * page's dispatcher, so the page composes nothing beside these builders. The figures the status stream moves, how long PrismCast has run and its memory, stand
 * in places of their own, which the server's render fills and the page writes by their text, so the markup the page compares holds neither.
 */

// The views the Overview's links open, each address composed as the page's tabs read it.
const CHANNELS_ADDRESS = addressOf("channels" satisfies MainTabId);
const CONFIG_ADDRESS = addressOf("config" satisfies MainTabId);
const SERVICES_ADDRESS = subtabAddressOf(CHANNELS_SUBTAB_GROUP, "services");
const SETTINGS_ADDRESS = subtabAddressOf(CONFIG_SUBTAB_GROUP, "settings");

/**
 * What the Overview's live cards are built from.
 */
export interface OverviewView {

  // The Overview's facts.
  readonly facts: OverviewFacts;

  // Whether the cards carry the figures' words in their markup. The server's render does, so its first paint shows them, and the page's does not, writing each
  // figure into its place by its text, so a figure's move leaves the markup the page compares as it stands.
  readonly figuresInMarkup: boolean;

  // How many services the login alert names, each a line of Needs attention ahead of the rows the facts and the system status raise.
  readonly logins: number;

  // The system status the page renders.
  readonly system: RenderedSystemStatus;

  // How long PrismCast has run, in seconds.
  readonly uptime: number;
}

/**
 * The id of each place the page writes a card into, the bar's chips the facts raise among them, which the server renders and the page reads.
 */
export const OVERVIEW_PLACES = {

  attention: "overview-attention-rows",
  barChips: "header-fact-chips",
  getStarted: "overview-get-started",
  plex: "overview-plex",
  status: "overview-status",
  streamsCount: "overview-streams-count",
  system: "overview-system"
} as const;

/**
 * What an upgrade from the page that waits on its restart leaves, the first sentence of Needs attention's row for that restart, which Check says while the
 * restart is owed and the upgrade route refuses a second upgrade with.
 */
export const UPGRADE_INSTALLED_SENTENCE = "The upgrade is installed, and PrismCast runs the earlier version until it starts again.";

/**
 * The id of each row of Needs attention the bar's Restart needed chip links to, which takes the focus a followed link hands it.
 */
const ATTENTION_ROW_IDS = {

  restart: "overview-attention-restart",
  upgrade: "overview-attention-upgrade"
} as const;

/**
 * The class of each place that shows a figure the status stream moves, which the page writes by its text, so a figure's move writes no control again: how long
 * PrismCast has run, which the page's one-second tick also writes as it counts on from the uptime it last received, and its memory.
 */
export const OVERVIEW_FIGURES = {

  memory: "overview-memory",
  uptime: "overview-uptime"
} as const;

/**
 * A figure the status stream moves.
 */
export type OverviewFigure = keyof typeof OVERVIEW_FIGURES;

/**
 * The addresses Connect a player offers to copy, each by the name a Copy button carries, with the id of the element holding it and what its copy's toast says.
 */
export const OVERVIEW_ADDRESSES = {

  playlist: { copied: "Playlist URL copied to clipboard.", id: "overview-playlist-url" },
  plex: { copied: "Plex address copied to clipboard.", id: "overview-plex-address" }
} as const;

/**
 * The name of an address Connect a player offers to copy.
 */
export type OverviewAddress = keyof typeof OVERVIEW_ADDRESSES;

/**
 * Reports whether a name a Copy button carries names an address Connect a player offers.
 * @param name - The name.
 * @returns True when the name is one of the addresses.
 */
export function isOverviewAddress(name: string): name is OverviewAddress {

  return Object.hasOwn(OVERVIEW_ADDRESSES, name);
}

/**
 * Renders what one player's entry of Connect a player holds: its name with the Copy of its address, the address, and how to add PrismCast to the player. The
 * entry's box is its caller's, so the Plex entry's box is the place the page writes it into.
 * @param options - The player.
 * @param options.address - The address, and which of the addresses it is, absent where the player has none to offer.
 * @param options.how - How to add PrismCast to the player, as markup.
 * @param options.name - The player's name.
 * @returns What the entry holds.
 */
export function renderPlayer({ address, how, name }: { address?: { name: OverviewAddress; value: string }; how: Markup; name: string }): Markup {

  const copy = address ? html("<button type=\"button\" class=\"btn btn-tinted btn-sm\" ", actionAttribute("click", ACTIONS.copyOverviewAddress), " data-address=\"",
    address.name, "\">Copy</button>") : "";
  const code = address ? html("<code class=\"overview-address\" id=\"", OVERVIEW_ADDRESSES[address.name].id, "\">", escapeHtml(address.value), "</code>") : "";

  return html("<div class=\"overview-connect-head\"><span>", escapeHtml(name), "</span>", copy, "</div>", code, "<p class=\"overview-connect-how\">", how, "</p>");
}

/**
 * Renders what Connect a player's Plex entry holds: the address Plex adds PrismCast at as an HDHomeRun tuner while the HDHomeRun emulation is on, or where to
 * turn it on while it is off. The emulation's switch and its port apply while a page is open, so the page writes the entry again from the facts. The server's
 * render takes the host the request named and the page the host of its own location, which differ behind a proxy that rewrites the host.
 * @param options - The entry's inputs.
 * @param options.host - The host Plex reaches PrismCast at: the request's for the server's render, and the page location's for the page's.
 * @param options.port - The emulation's port, or null while it is off.
 * @returns What the entry holds.
 */
export function renderPlexPlayer({ host, port }: { host: string; port: Nullable<number> }): Markup {

  if(port === null) {

    return renderPlayer({ how: html("The HDHomeRun emulation Plex finds PrismCast through is off. Turn it on under Channels DVR and Plex in ",
      "<a href=\"", escapeHtml(SETTINGS_ADDRESS), "\">Settings</a>."), name: "Plex" });
  }

  return renderPlayer({ address: { name: "plex", value: host + ":" + String(port) }, how: html("Add as an HDHomeRun tuner. <a href=\"",
    escapeHtml(helpAddress("add-to-plex")), "\">Show me how</a>"), name: "Plex" });
}

/**
 * How many cells a stream's row of the Streams card holds, which the row the card shows while no stream plays and a stream's details each span.
 */
export const STREAMS_COLUMNS = 7;

/**
 * The Streams card's row while no stream plays, which the server renders and the page's stream table writes once the last stream ends.
 */
export const STREAMS_EMPTY_ROW = html("<tr class=\"empty-row\"><td colspan=\"", STREAMS_COLUMNS, "\" class=\"empty-state\"><p class=\"empty-state-title\">",
  "No streams are playing</p><p class=\"empty-state-text\">A stream starts when Channels DVR or Plex tunes a PrismCast channel.</p></td></tr>");

// A list of names in English, "A and B" or "A, B, and C", as every other sentence on the page that names several services joins them.
const NAME_LIST_FORMAT = new Intl.ListFormat("en", { type: "conjunction" });

// The day an upgrade of Chrome happened on, as the System card says it.
const UPGRADE_DATE_FORMAT = new Intl.DateTimeFormat("en", { day: "numeric", month: "short", year: "numeric" });

// The seconds in each unit a running time reads in.
const SECONDS_PER_MINUTE = 60;
const SECONDS_PER_HOUR = 3600;
const SECONDS_PER_DAY = 86400;

/**
 * Words how long PrismCast has run in its largest whole unit, "12 minutes", "3 hours" or "6 days", as the status line and the System card say it.
 * @param seconds - How long PrismCast has run, in seconds.
 * @returns The running time in words.
 */
export function formatRunningFor(seconds: number): string {

  if(seconds < SECONDS_PER_MINUTE) {

    return "under a minute";
  }

  if(seconds < SECONDS_PER_HOUR) {

    return plural(Math.floor(seconds / SECONDS_PER_MINUTE), "minute");
  }

  if(seconds < SECONDS_PER_DAY) {

    return plural(Math.floor(seconds / SECONDS_PER_HOUR), "hour");
  }

  return plural(Math.floor(seconds / SECONDS_PER_DAY), "day");
}

/**
 * Reads each figure's words from what the cards read: how long PrismCast has run and its memory, which the server renders into the figures' places and the page
 * writes into them by their text.
 * @param view - What the cards read.
 * @returns Each figure's words.
 */
export function readOverviewFigures({ system, uptime }: Pick<OverviewView, "system" | "uptime">): Readonly<Record<OverviewFigure, string>> {

  return { memory: String(system.memory) + " MB", uptime: formatRunningFor(uptime) };
}

/**
 * A state the bar's health indicator and the Overview show: the health a status dot draws it in, its name, and the sentence the bar's health panel says of it.
 */
export interface HealthState {

  // The health state the dot names: a stream's health, which Chrome's states take, or the page's own Connecting.
  readonly health: StreamHealthStatus | "connecting";

  // The state's name.
  readonly name: string;

  // What the state means, the sentence the health panel's one line says after the name.
  readonly sentence: string;
}

/**
 * Reads Chrome's state from the system status: offline while it is not connected, waiting to relaunch while it is marked unable to start a capture, and ready
 * otherwise, in that order. It is the one reading of Chrome's state, which the bar's indicator and its panel, the status line, the System card and Needs
 * attention each take, so none of them names a status its own way.
 * @param system - The system status.
 * @returns The state.
 */
export function readChromeState({ browser }: RenderedSystemStatus): HealthState {

  if(!browser.connected) {

    return { health: "error", name: "Offline", sentence: "PrismCast has no running Chrome to capture with." };
  }

  return browser.captureImpaired ?
    { health: "recovering", name: "Relaunch pending", sentence: "Chrome could not start a capture, and new tunes are refused until it relaunches." } :
    { health: "healthy", name: "Ready", sentence: "Chrome is connected and ready to capture." };
}

/**
 * The states of the page's own connection to PrismCast that the bar's health indicator shows in Chrome's place: Connecting until the status stream's first
 * event, and Updates paused while the stream is down.
 */
export const PAGE_STATES = {

  connecting: { health: "connecting", name: "Connecting", sentence: "This page is connecting to PrismCast." },
  paused: { health: "error", name: "Updates paused", sentence: "This page's live updates have paused." }
} as const satisfies Record<string, HealthState>;

/**
 * Words Chrome's state as a phrase that names Chrome first, "Chrome offline" or "Chrome relaunch pending", as the status line and the bar's indicator say it.
 * @param state - Chrome's state.
 * @returns The phrase.
 */
export function formatChromeState(state: HealthState): string {

  return "Chrome " + state.name.toLowerCase();
}

/**
 * Renders the bar's health panel's one line: the state's dot, its name and what it means. The server renders the page's Connecting state into it, and the status
 * display writes each state it shows the indicator in.
 * @param state - The state the indicator shows.
 * @returns The line.
 */
export function renderHealthLine(state: HealthState): Markup {

  return html(generateStatusDot(state.health), "<span><span id=\"health-popover-state\">", escapeHtml(state.name), "</span>. ", escapeHtml(state.sentence),
    "</span>");
}

/**
 * Renders the bar's chips the facts raise beside the login alert's: Restart needed while saved settings wait on a restart or an upgrade left one owed, a link
 * to the row of Needs attention that says so, the settings' row first, and Update while a newer release is available, whose press opens What's new. Each shows
 * at every width under its own words, the status group taking a line of its own for its alerts where they do not fit beside the stream count.
 * @param facts - The facts.
 * @returns The chips, empty while the facts raise none.
 */
export function renderBarChips(facts: OverviewFacts): Markup {

  const waiting = facts.restartPending.length > 0;
  const restart = (waiting || facts.upgradeRestartOwed) ? html("<a class=\"header-chip header-chip-restart\" href=\"#",
    waiting ? ATTENTION_ROW_IDS.restart : ATTENTION_ROW_IDS.upgrade, "\">Restart needed</a>") : "";
  const update = (facts.update === null) ? "" : html("<button type=\"button\" class=\"header-chip header-chip-update\" ",
    actionAttribute("click", ACTIONS.openChangelogModal), ">Update</button>");

  return html(restart, update);
}

/**
 * Renders the place that shows a figure, holding its words where the view's markup carries them and empty where the page writes them by their text.
 * @param view - What the cards read.
 * @param figure - The figure.
 * @returns The place.
 */
function renderFigure(view: OverviewView, figure: OverviewFigure): Markup {

  return html("<span class=\"", OVERVIEW_FIGURES[figure], "\">", view.figuresInMarkup ? escapeHtml(readOverviewFigures(view)[figure]) : "", "</span>");
}

/**
 * Renders one row of a card: its glyph or step mark, its title with the line beneath it, and its acts.
 * @param options - The row.
 * @param options.acts - The row's acts, empty for a row with none.
 * @param options.className - The row's own class beside the shared one.
 * @param options.id - The row's id, for a row a link elsewhere names, which then takes the focus the link hands it, none when absent.
 * @param options.mark - The row's glyph or step mark.
 * @param options.sub - The line beneath the title.
 * @param options.title - The row's title.
 * @returns The row.
 */
function renderRow({ acts, className, id, mark, sub, title }: { acts: Markup; className: string; id?: string; mark: Markup; sub: Markup; title: string }): Markup {

  return html("<div class=\"overview-row ", escapeHtml(className), "\"", id ? html(" id=\"", escapeHtml(id), "\" tabindex=\"-1\"") : "", ">", mark,
    "<div class=\"overview-row-text\"><span class=\"overview-row-title\">", escapeHtml(title), "</span><span class=\"overview-row-sub\">", sub, "</span></div>",
    acts ? html("<div class=\"overview-row-acts\">", acts, "</div>") : "", "</div>");
}

/**
 * Renders a row's round glyph, a character read as part of the drawing alone.
 * @param glyph - The glyph's character, as markup.
 * @param tone - The glyph's tone: the accent for news, the warning's for a fault.
 * @returns The glyph.
 */
function renderGlyph(glyph: Markup, tone: "accent" | "warning"): Markup {

  return html("<span class=\"overview-glyph overview-glyph-", tone, "\" aria-hidden=\"true\">", glyph, "</span>");
}

/**
 * Lists the rows of Needs attention the facts and the system status raise, each with its act, in the order the list reads after the login alert's lines: an
 * update that is available, saved settings waiting on a restart, a restart an upgrade left owed, Chrome offline or unable to start a capture, the channels
 * file failing to load, and every stream slot in use.
 * @param view - What the cards read.
 * @returns The rows, empty when nothing beside a login needs attention.
 */
function listAttentionRows({ facts, system }: OverviewView): Markup[] {

  const rows: Markup[] = [];

  if(facts.update !== null) {

    rows.push(renderRow({

      acts: html("<button type=\"button\" class=\"btn btn-secondary btn-sm\" ", actionAttribute("click", ACTIONS.openChangelogModal), ">What's new</button>",
        "<button type=\"button\" class=\"btn btn-tinted btn-sm\" ", actionAttribute("click", ACTIONS.startUpgrade), ">Upgrade</button>"),
      className: "overview-attention-update",
      mark: renderGlyph(html("&#8593;"), "accent"),
      sub: escapeHtml("You are running v" + facts.version + "."),
      title: "PrismCast v" + facts.update + " is available"
    }));
  }

  if(facts.restartPending.length > 0) {

    const count = facts.restartPending.length;
    const { active } = system.streams;

    // Restart shows only where PrismCast runs as a service, the one place its route can restart it, and says which running streams a restart would interrupt.
    const restart = facts.runsAsService ? html("<button type=\"button\" class=\"btn btn-tinted btn-sm\" ", actionAttribute("click", ACTIONS.restartFromOverview),
      ">Restart</button>") : "";
    const interrupts = (facts.runsAsService && (active > 0)) ? (" Restarting now interrupts " + plural(active, "stream") + ".") : "";

    rows.push(renderRow({

      acts: html("<a class=\"btn btn-secondary btn-sm\" href=\"", escapeHtml(CONFIG_ADDRESS), "\">Show settings</a>", restart),
      className: "overview-attention-restart",
      id: ATTENTION_ROW_IDS.restart,
      mark: renderGlyph(html("&#8635;"), "accent"),
      sub: escapeHtml(NAME_LIST_FORMAT.format(facts.restartPending.map(({ label }) => label)) + "." + interrupts),
      title: plural(count, "saved setting") + agreeing(count, " takes", " take") + " effect after a restart"
    }));
  }

  if(facts.upgradeRestartOwed) {

    rows.push(renderRow({ acts: html(), className: "overview-attention-upgrade", id: ATTENTION_ROW_IDS.upgrade, mark: renderGlyph(html("&#8635;"), "accent"),
      sub: html(UPGRADE_INSTALLED_SENTENCE, " Stop PrismCast and start it the way you usually do."),
      title: "Restart PrismCast to finish the upgrade" }));
  }

  // Chrome's rows branch on its one state: the Offline row's line is the state's own sentence, and the relaunch row's title and line say more than the state's.
  const chrome = readChromeState(system);

  switch(chrome.health) {

    case "error": {

      rows.push(renderRow({ acts: html(), className: "overview-attention-chrome", mark: renderGlyph(html("!"), "warning"), sub: escapeHtml(chrome.sentence),
        title: "Chrome is offline" }));

      break;
    }

    case "recovering": {

      rows.push(renderRow({ acts: html(), className: "overview-attention-chrome", mark: renderGlyph(html("!"), "warning"),
        sub: html("New tunes are refused until it relaunches. Streams already playing continue."), title: "Chrome could not start a capture" }));

      break;
    }

    default: {

      // A ready Chrome raises no row.
      break;
    }
  }

  if(facts.channelsFileError) {

    rows.push(renderRow({ acts: html("<a class=\"btn btn-secondary btn-sm\" href=\"", escapeHtml(CHANNELS_ADDRESS), "\">Show channels</a>"),
      className: "overview-attention-channels",
      mark: renderGlyph(html("!"), "warning"), sub: html("Your own channels are off until the file is fixed."), title: "The channels file could not be loaded" }));
  }

  if(system.streams.active >= system.streams.limit) {

    rows.push(renderRow({ acts: html("<a class=\"btn btn-secondary btn-sm\" href=\"", escapeHtml(SETTINGS_ADDRESS), "\">Change the limit</a>"),
      className: "overview-attention-slots",
      mark: renderGlyph(html("!"), "warning"),
      sub: html("A new tune takes the slot of a stream no one is watching, or is refused."),
      title: "Every stream slot is in use" }));
  }

  return rows;
}

/**
 * Renders the rows of Needs attention the facts and the system status raise, which stand beneath the login alert's lines in the one card.
 * @param view - What the cards read.
 * @returns The rows, empty when nothing beside a login needs attention.
 */
export function renderAttentionRows(view: OverviewView): Markup {

  return joinMarkup(listAttentionRows(view));
}

/**
 * Renders the status line: PrismCast running normally, or how many things need attention, beneath it how many streams play, Chrome's state and how long
 * PrismCast has run.
 * @param view - What the cards read.
 * @returns The status line.
 */
export function renderOverviewStatus(view: OverviewView): Markup {

  const attention = view.logins + listAttentionRows(view).length;
  const { active } = view.system.streams;
  const chrome = readChromeState(view.system);
  const streams = (active === 0) ? "Nothing playing" : (plural(active, "stream") + " playing");
  const title = (attention === 0) ? "PrismCast is running normally" : (plural(attention, "thing") + agreeing(attention, " needs", " need") + " your attention");
  const mark = (attention === 0) ? renderGlyph(html("&#10003;"), "accent") : renderGlyph(html("!"), "warning");

  return html("<div class=\"overview-status", (attention === 0) ? " overview-status-ok" : "", "\">", mark, "<div><h2 class=\"overview-status-title\">",
    escapeHtml(title), "</h2><p class=\"overview-status-line\">", escapeHtml(streams + " · " + formatChromeState(chrome) + " · Running for "),
    renderFigure(view, "uptime"), "</p></div></div>");
}

/**
 * Renders the words beneath the services step: the services chosen in their order, or the step's ask.
 * @param services - The chosen services.
 * @param steps - Where each step stands.
 * @returns The words.
 */
function servicesStepWords(services: readonly OverviewService[], steps: GetStartedSteps): string {

  if(services.length > 0) {

    return NAME_LIST_FORMAT.format(services.map(({ name }) => name)) + agreeing(services.length, ".", ", in that order.");
  }

  return steps.services ? "None chosen, so every service is in the playlist." : "Pick the services you subscribe to, so the playlist lists their channels.";
}

/**
 * Words the names that still need a login as one sentence, "NBC still needs a login." or "Hulu and NBC still need a login."
 * @param names - The names, at least one.
 * @returns The sentence.
 */
function stillNeedWords(names: readonly string[]): string {

  return NAME_LIST_FORMAT.format(names) + agreeing(names.length, " still needs a login.", " still need a login.");
}

/**
 * Renders the words beneath the login step: how many chosen services are logged in and which still need a login, or the step's ask, and after them the sites
 * that still need a login, a sentence of their own. While no service is chosen, the services the login alert names stand in a sentence of their own after the
 * step's ask, ahead of the sites'.
 * @param facts - The facts the words read.
 * @param steps - Where each step stands.
 * @returns The words.
 */
function loginStepWords({ services, sitesNeedingLogin, unlistedServicesNeedingLogin }: Pick<OverviewFacts, "services" | "sitesNeedingLogin" |
  "unlistedServicesNeedingLogin">, steps: GetStartedSteps): string {

  const sites = (sitesNeedingLogin.length === 0) ? "" : (" " + stillNeedWords(sitesNeedingLogin));
  const unlisted = (unlistedServicesNeedingLogin.length === 0) ? "" : (" " + stillNeedWords(unlistedServicesNeedingLogin));

  if(!steps.services) {

    return "Choose your services first." + unlisted + sites;
  }

  if(services.length === 0) {

    return (unlisted ? ("No service is chosen." + unlisted) : "No service is chosen, so none needs a login.") + sites;
  }

  const needing = services.filter(({ needsLogin }) => needsLogin);

  if(needing.length > 0) {

    return String(services.length - needing.length) + " of " + String(services.length) + " logged in. " + stillNeedWords(needing.map(({ name }) => name)) + sites;
  }

  // While a site needs a login, the sentence names the chosen services as services, so it reads apart from the sites' sentence after it.
  if(sites) {

    return agreeing(services.length, NAME_LIST_FORMAT.format(services.map(({ name }) => name)) + " is logged in.",
      "All " + String(services.length) + " services are logged in.") + sites;
  }

  return agreeing(services.length, "Logged in.", "All " + String(services.length) + " are logged in.");
}

/**
 * Renders one step of Get started: its mark, a check once it holds and its number until then, its title, the words beneath it and its act.
 * @param options - The step.
 * @param options.act - The step's act, empty for a step with none.
 * @param options.done - Whether the step holds.
 * @param options.number - The step's number.
 * @param options.sub - The words beneath the title, as markup.
 * @param options.title - The step's title.
 * @returns The step's row.
 */
function renderStep({ act, done, number, sub, title }: { act: Markup; done: boolean; number: number; sub: Markup; title: string }): Markup {

  const mark = html("<span class=\"overview-step-mark\" role=\"img\" aria-label=\"", done ? "Done" : html("Step ", number), "\">", done ? "&#10003;" : number,
    "</span>");

  return renderRow({ acts: act, className: done ? "overview-step overview-step-done" : "overview-step", mark, sub, title });
}

/**
 * Renders Get started: its steps with how many hold and Hide, each step ticking from the facts, and nothing once the server keeps Get started done. The page
 * renders nothing in its place once its Hide was pressed in this browser.
 * @param facts - The facts the steps read.
 * @returns Get started, empty once it is done.
 */
export function renderGetStarted(facts: OverviewFacts): Markup {

  if(facts.getStartedDone) {

    return html();
  }

  const steps = readGetStartedSteps(facts);
  const held = Object.values(steps).filter(Boolean).length;
  const needing = facts.services.find(({ needsLogin }) => needsLogin);
  const total = Object.keys(steps).length;

  return html("<section class=\"overview-get-started\" aria-labelledby=\"overview-get-started-title\"><div class=\"overview-head\">",
    "<h2 id=\"overview-get-started-title\">Get started</h2><span class=\"overview-progress\">", held, " of ", total,
    " <progress class=\"overview-meter\" max=\"", total, "\" value=\"", held, "\" aria-label=\"Steps done\"></progress>",
    "<button type=\"button\" class=\"btn-link\" ", actionAttribute("click", ACTIONS.hideGetStarted), ">Hide</button></span></div><div class=\"card\">",
    renderStep({ act: steps.services ? html("<a class=\"btn btn-secondary btn-sm\" href=\"", escapeHtml(SERVICES_ADDRESS), "\">Change</a>") :
      html("<a class=\"btn btn-primary btn-sm\" href=\"", escapeHtml(SERVICES_ADDRESS), "\">Choose services</a>"), done: steps.services, number: 1,
    sub: escapeHtml(servicesStepWords(facts.services, steps)), title: "Choose your streaming services" }),
    renderStep({ act: (needing && steps.services) ? html("<button type=\"button\" class=\"btn btn-primary btn-sm\" ", actionAttribute("click", ACTIONS.startServiceLogin),
      " data-service=\"", escapeHtml(needing.tag), "\">", escapeHtml("Log in to " + needing.name), "</button>") : html(), done: steps.login, number: 2,
    sub: escapeHtml(loginStepWords(facts, steps)), title: "Log in to your services" }),
    renderStep({ act: steps.player ? html() : html("<button type=\"button\" class=\"btn btn-tinted btn-sm\" ", actionAttribute("click", ACTIONS.copyOverviewAddress),
      " data-address=\"playlist\">Copy playlist URL</button>"), done: steps.player, number: 3, sub: html("Copy the address from Connect a player. <a href=\"",
      escapeHtml(helpAddress("add-to-channels-dvr")), "\">Show me how</a>"), title: "Add PrismCast to Channels DVR or Plex" }),
    renderStep({ act: html(), done: steps.watch, number: 4, sub: html("Tune any PrismCast channel in your player. It appears under Streams while it plays."),
      title: "Watch a channel" }),
    "</div></section>");
}

/**
 * Renders the Streams card's count: how many streams play of the most PrismCast runs at once.
 * @param system - The system status.
 * @returns The count.
 */
export function renderStreamsCount(system: RenderedSystemStatus): Markup {

  return escapeHtml(String(system.streams.active) + " of " + String(system.streams.limit) + " playing");
}

/**
 * Renders one fact of the System card: its name and what it says.
 * @param name - The fact's name.
 * @param value - What it says, as markup.
 * @returns The fact.
 */
function renderFact(name: string, value: Markup): Markup {

  return html("<div class=\"overview-fact\"><dt>", escapeHtml(name), "</dt><dd>", value, "</dd></div>");
}

/**
 * Words a count of the services or the sites that need a login, as the System card's Services line says it after the words before it: ", 1 site needs login"
 * or ", 2 services need login".
 * @param count - How many need a login.
 * @param word - What they are, singular.
 * @returns The words, empty when none does.
 */
function needLoginWords(count: number, word: string): string {

  return (count === 0) ? "" : (", " + plural(count, word) + agreeing(count, " needs login", " need login"));
}

/**
 * Renders the words the System card says of the chosen services and their logins, with the count of the sites that need a login after them. While no service
 * is chosen, the count of the services the login alert names stands ahead of the sites'.
 * @param facts - The facts the words read.
 * @returns The words.
 */
function servicesFactWords({ services, sitesNeedingLogin, unlistedServicesNeedingLogin }: Pick<OverviewFacts, "services" | "sitesNeedingLogin" |
  "unlistedServicesNeedingLogin">): string {

  const sites = sitesNeedingLogin.length;
  const siteWords = needLoginWords(sites, "site");

  if(services.length === 0) {

    return "None chosen" + needLoginWords(unlistedServicesNeedingLogin.length, "service") + siteWords;
  }

  const needing = services.filter(({ needsLogin }) => needsLogin).length;

  // A site that needs a login takes the place of the words saying every chosen service is logged in.
  if(needing === 0) {

    return String(services.length) + ((sites > 0) ? siteWords : agreeing(services.length, ", logged in", ", all logged in"));
  }

  return String(services.length) + ", " + String(needing) + agreeing(needing, " needs login", " need login") + siteWords;
}

/**
 * Renders the words the System card says of updates: the upgrade installed while it waits on its restart, the update on offer, or up to date.
 * @param facts - The facts the words read.
 * @returns The words.
 */
function updatesFactWords({ update, upgradeRestartOwed }: Pick<OverviewFacts, "update" | "upgradeRestartOwed">): string {

  if(upgradeRestartOwed) {

    return "Upgrade installed, restart needed";
  }

  return (update === null) ? "Up to date" : (update + " available");
}

/**
 * Renders the System card's facts: Chrome's state, its version with its last upgrade, the channels the playlist lists, the chosen services and their logins
 * with the sites that need one, the version PrismCast runs with What's new, the check for updates and its answer, how long PrismCast has run, and its memory.
 * Every value is escaped, the update's version among them, which arrives from the package registry over the network. The running time and the memory stand in
 * places of their own, so the page writes their moves by their text and the card's markup changes only with a change of the card's own.
 * @param view - What the cards read.
 * @returns The facts.
 */
export function renderSystemFacts(view: OverviewView): Markup {

  const { facts, system } = view;
  const chrome = readChromeState(system);
  const upgrade = facts.chrome?.upgrade;
  const chromeVersion = facts.chrome ? renderFact("Chrome version", html(escapeHtml(facts.chrome.version), upgrade ?
    html("<span class=\"overview-fact-note\">", escapeHtml("Upgraded from " + upgrade.from + " on " + UPGRADE_DATE_FORMAT.format(upgrade.at)), "</span>") : "")) :
    html();

  return joinMarkup([
    renderFact("Chrome browser", html(generateStatusDot(chrome.health), escapeHtml(chrome.name))),
    chromeVersion,
    renderFact("Channels", html("<a href=\"", escapeHtml(CHANNELS_ADDRESS), "\">", escapeHtml(String(facts.channels) + " in your playlist"), "</a>")),
    renderFact("Services", html("<a href=\"", escapeHtml(SERVICES_ADDRESS), "\">", escapeHtml(servicesFactWords(facts)), "</a>")),
    renderFact("Version", html("<span class=\"version-container\">", escapeHtml(facts.version), " &middot; <a href=\"#\" class=\"version\" ",
      actionAttribute("click", ACTIONS.openChangelogModal), " ", PREVENT_DEFAULT_ATTRIBUTES.click, ">What's new</a></span>")),
    renderFact("Updates", html(escapeHtml(updatesFactWords(facts)),
      "<button type=\"button\" class=\"btn btn-secondary btn-sm version-check\" ", actionAttribute("click", ACTIONS.checkForUpdates), ">Check</button>")),
    renderFact("Running for", renderFigure(view, "uptime")),
    renderFact("Memory", renderFigure(view, "memory"))
  ]);
}
