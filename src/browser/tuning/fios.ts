/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * fios.ts: Verizon Fios TV guide channel selection, with the page preparation the site needs before its bundle runs and the renewal its short-lived sign-in needs.
 */
import { BROADCAST_NETWORKS, installOncePerPage, installReduxStoreFinder, logAvailableChannels, normalizeChannelName, untilRead, untilSelector, waitOnGuide,
  walkIntoDraft } from "./shared.ts";
import type { ChannelSelectionProfile, ChannelSelectorResult, DiscoveredChannel, GuideLineup, Nullable, ProviderModule } from "../../types/index.ts";
import { LOG, evaluateWithAbort, pollUntil, withEvaluateBound } from "../../utils/index.ts";
import { buildDiscoveredChannelsFromCache, createProviderChannelCache, dedupeCacheEntries } from "./cache.ts";
import { CONFIG } from "../../config/index.ts";
import type { Page } from "puppeteer-core";
import type { ProviderChannelCacheTarget } from "./cache.ts";
import { isPageWaitError } from "../pageWait.ts";
import { logAutoDismiss } from "../consent.ts";

/* Fios TV's web guide is a React application whose react-redux store holds the account's whole lineup and its entitlements, so the lineup is read from the store
 * in one evaluate rather than from the virtualized guide grid. A channel cannot be reached by URL or by a store action: the player mounts from component-local
 * state only when a program card's Watch now is clicked, so a tune scrolls the channel's guide row into view, clicks its current program cell, and clicks Watch
 * now on the card that opens.
 *
 * The site runs a devtools detector that blocks the page thread with an alert on any page a CDP client attaches to, and that skips itself when a session-storage
 * flag is set before its bundle runs. Its bundle also starts push messaging on every load, and in a browser launched with notifications disabled the messaging's
 * support check finds no Notification API, so the site shows its "Browser Notification" prompt and ends the session as a private one. The strategy's prepare hook
 * installs one new-document script that sets the flag, defines the minimal notification and push API the support check reads, and watches the document for the
 * site's own prompts, and every document load of a Fios page runs the hook first, so the tune, the reload, the discovery walk, the session renewal's page and the
 * sign-in tab all load with the detector standing down and the session intact.
 *
 * The site keeps its sign-in in a token that lives thirty minutes, kept in local storage, and renews it six minutes before its stored expiry only while one of its
 * pages is open; a load already inside that window renews at once, and a load whose bootup fails clears the session. So the provider declares session renewal:
 * the scheduler opens the site's home page shortly before the stored expiry, and the expiry reader here tells it whether the token moved forward.
 *
 * Whether the site plays a subscribed station depends on where its session is: each entitlement carries a rights code, and the session's bootup, in the same
 * store, says whether the session is in the home. So the listing - discovery's answer and the cached lineup - carries only the channels the site plays in this
 * session, while the cache keeps every entitled channel, so a tune of a channel the listing leaves out still reaches its row and meets the site's own refusal.
 */

// The live guide every tune and discovery walk loads.
const FIOS_GUIDE_URL = "https://tv.verizon.com/watch/guide/";

// The site's home page, which the session renewal opens: it is on the origin whose local storage holds the session, and its load runs the site's bootup, the step
// that renews a token inside the renewal window.
const FIOS_HOME_URL = "https://tv.verizon.com/watch/home/";

/* The session renewal's timings. The lead places the renewal page's open inside the site's six-minute renewal window, where a load renews at once, with room
 * before the expiry for the hold and a failed attempt's re-arm. The hold, counted from the document's load, covers the renewal a load of the home page was
 * measured making within about twenty-five seconds of its start.
 */
const FIOS_RENEWAL_LEAD_MS = 240000;
const FIOS_RENEWAL_HOLD_MS = 30000;

// The site's host. The preparation script runs on the documents a prepared page loads, sign-in redirects included, in the main frame and the frames Puppeteer knows at
// attach, and a cross-site frame attached later can miss it. It acts on this host alone.
const FIOS_SITE_HOST = "tv.verizon.com";

// The once-per-page key the preparation script installs under.
const FIOS_OPT_OUT_INSTALL_KEY = "fios-devtools-opt-out";

// The guide's HD marker at the end of a sign or a name, with or without the space before it ("CNN HD", "FoxNewsHD").
const HD_MARKER = /\s?HD$/i;

// The same marker standing before a trailing feed parenthetical ("Showtime HD (West)").
const HD_MARKER_BEFORE_FEED = /\s?HD(?= \([^)]*\)$)/i;

// US broadcast call letters, the second word of a local affiliate's sign ("CBS" followed by the station's letters).
const CALL_LETTERS = /^[KW][A-Z]{2,3}$/;

// The rights codes the site's guide plays an entitled station at: 3 or 7 while the session is in the home, and 7 alone out of it. No other code plays in the web
// client.
const IN_HOME_RIGHTS: ReadonlySet<number> = new Set([ 3, 7 ]);
const OUT_OF_HOME_RIGHTS: ReadonlySet<number> = new Set([7]);

// The guide's channel rows. The guide mounts its rows in batches as it renders, and only the program cells of rows near the viewport are rendered.
const ROW_SELECTOR = "#schedule-container .prog-holder";

// The cadence and ceiling of the wait for the guide's dialogs to close once the strategy has clicked their close buttons, before the program cell is clicked.
const MODAL_CLEAR_CADENCE_MS = 100;
const MODAL_CLEAR_CEILING_MS = 3000;

// The cadence of the lineup read, which runs under the video timeout.
const RENDER_CADENCE_MS = 250;

// The cadence and ceiling of the waits after the cell click: for the program card or the player, and after a Watch now click for the player.
const CARD_CADENCE_MS = 100;
const CARD_CEILING_MS = 8000;

/**
 * One lineup row as the in-page reader returns it: the guide's service id and station id, the channel number, the sign and the full guide name with their
 * whitespace collapsed, whether the row is the HD feed, and the number of the HD row an SD row names.
 */
export interface FiosLineupRow {

  hd: boolean;
  hdeNum: string;
  name: string;
  num: string;
  sId: string;
  sign: string;
  tsId: string;
}

/**
 * One station's entitlement as the in-page reader returns it: the station id, and the rights code the site decides the station's playability by, or null when
 * the entry carries no numeric code.
 */
export interface FiosEntitlement {

  cr: Nullable<number>;
  id: string;
}

/**
 * The in-page reader's answer: every lineup row in the guide's order, the account's entitlement to each station, one per station id, and whether the site's
 * session is in the home.
 */
export interface FiosLineupRead {

  entitled: FiosEntitlement[];
  inHome: boolean;
  rows: FiosLineupRow[];
}

// One row of the store's guide catalog, in the fields the reader takes from it.
interface FiosStoreRow {

  cNa?: string;
  cSign?: string;
  num?: string;
  refChannels?: { hdeNum?: string };
  sId?: string;
  tags?: { HD?: string };
  tsId?: string;
}

// The rows of one station, in lineup order. A station exists only once it has a row, so its first row is always there.
type FiosStation = [FiosLineupRow, ...FiosLineupRow[]];

// A cached channel: the discovery shape, the guide row a tune scrolls to and clicks, with its number and station id, and whether the site plays the channel in
// this session.
interface FiosChannelEntry {

  discovered: DiscoveredChannel;
  num: string;
  playable: boolean;
  sId: string;
  tsId: string;
}

// The program card's state after the cell click, as one read sees it: Watch now clicked, the player already mounted, or a refusal card with its first line.
type FiosCardState = { kind: "player" } | { kind: "refused"; line: string } | { kind: "watch" };

/**
 * Projects a cached channel onto the discovery shape it reports, for the cache's own projection and for the listing alike.
 * @param entry - The cached channel.
 * @returns The channel's discovery shape.
 */
function fiosDiscovered(entry: FiosChannelEntry): DiscoveredChannel {

  return entry.discovered;
}

// Unified channel cache for Fios TV. Maps normalized selectors, and every member row's lowercased sign and number, to the channel's combined discovery and tuning
// data, every entitled channel included, whether or not the site plays it here. Populated from every tune's lineup read and from discovery. Cleared on browser
// disconnect through the strategy's clearCache.
const fiosCache = createProviderChannelCache<FiosChannelEntry>(fiosDiscovered);

/**
 * Projects the channels the site plays in this session out of a cache's entries, one per channel and sorted by name as the cache's own projection gives them.
 * This is the listing discovery answers and the cached lineup serves.
 * @param entries - The cache's entry values, aliases included.
 * @returns The channels the site plays here.
 */
function listPlayable(entries: Iterable<FiosChannelEntry>): DiscoveredChannel[] {

  return buildDiscoveredChannelsFromCache(Array.from(entries).filter((entry) => entry.playable), fiosDiscovered);
}

/**
 * Answers the cached lineup as the listing serves it: null while the cache holds no complete lineup, the cache's own answer for a lineup not yet read, and
 * otherwise the channels the site plays in this session.
 * @returns The cached channels the site plays here, or null.
 */
function cachedFiosChannels(): Nullable<DiscoveredChannel[]> {

  return (fiosCache.cached() === null) ? null : listPlayable(fiosCache.map.values());
}

/**
 * Removes the guide's HD marker from a sign or a name, at its end or before a trailing feed parenthetical.
 * @param text - The sign or name.
 * @returns The text without its HD marker.
 */
function stripHdMarker(text: string): string {

  return text.replace(HD_MARKER, "").replace(HD_MARKER_BEFORE_FEED, "");
}

/**
 * In-page preparation of a Fios document before the site's bundle runs, on the site's own host and nowhere else. It sets the devtools detector's opt-out flag,
 * which the detector reads before it arms, leaving alone storage a document refuses. It defines the minimal notification and push API the site's push messaging
 * checks for, each member only when the browser lacks it, because a browser launched with notifications disabled exposes none of them and the site answers their
 * absence by ending the session as a private one; the permission reads granted, so the site never asks. And it watches the document for the site's own prompts
 * for the page's life, closing the default-channel prompt and the notification prompt whenever one of them is open. The watcher recognizes each by its own
 * marker and closes no other dialog, because the program card and the refusal card are dialogs the strategy reads.
 *
 * This function crosses the page.evaluateOnNewDocument boundary by source serialization, so it references only its argument and the page's window and document
 * globals; the host arrives as the argument because a module constant named here would be undefined in the page. The watcher observes the Document node itself,
 * because a new-document script runs before the parser inserts the html element, and the document's subtree takes in everything the parser adds. It reads class
 * changes as well as insertions, because the site's dialogs take their show class after they mount, so the insertion alone arrives before the dialog is open.
 * @param host - The site's host.
 */
function prepareFiosDocument(host: string): void {

  if(window.location.hostname !== host) {

    return;
  }

  try {

    window.sessionStorage.setItem("devtoolstatus", "true");
  } catch {

    // A document whose storage is refused has no detector to stand down.
  }

  // A notification the site builds shows nothing, and a permission request answers granted at once, through the callback form and the promise form alike.
  class FiosNotification {

    static readonly permission = "granted";

    onclick: null;
    onclose: null;
    onerror: null;
    onshow: null;

    constructor() {

      this.onclick = null;
      this.onclose = null;
      this.onerror = null;
      this.onshow = null;
    }

    static async requestPermission(callback?: unknown): Promise<string> {

      if(typeof callback === "function") {

        (callback as (permission: string) => void)("granted");
      }

      return Promise.resolve("granted");
    }

    close(): void {

      // A notification that never showed has nothing to close.
    }
  }

  // The support check reads only that a push manager exists, so the class is empty by design.
  // eslint-disable-next-line @typescript-eslint/no-extraneous-class
  class FiosPushManager {}

  class FiosPushSubscription {

    getKey(): null {

      return null;
    }
  }

  for(const [ name, member ] of [ [ "Notification", FiosNotification ], [ "PushManager", FiosPushManager ], [ "PushSubscription", FiosPushSubscription ] ] as const) {

    if(!(name in window)) {

      Object.defineProperty(window, name, { configurable: true, value: member, writable: true });
    }
  }

  const registration = window.ServiceWorkerRegistration.prototype;

  if(!Object.hasOwn(registration, "showNotification")) {

    Object.defineProperty(registration, "showNotification", { configurable: true, value: async (): Promise<void> => Promise.resolve(), writable: true });
  }

  // On every batch of document changes, each open dialog the watcher recognizes is closed through its own close button: the default-channel prompt by its title's
  // class, and the notification prompt by its title's text, a backstop behind the API above.
  const closeRecognizedDialogs = (): void => {

    for(const dialog of Array.from(document.querySelectorAll(".modal.show .modal-dialog"))) {

      const isDefaultChannelPrompt = dialog.querySelector(".ConfigureDefaultChannelTitle") !== null;
      const isNotificationPrompt = dialog.querySelector(".modal-title")?.textContent.trim() === "Browser Notification";

      if(isDefaultChannelPrompt || isNotificationPrompt) {

        dialog.querySelector<HTMLElement>(".btn-close")?.click();
      }
    }
  };

  new window.MutationObserver(closeRecognizedDialogs).observe(document, { attributeFilter: ["class"], attributes: true, childList: true, subtree: true });
}

/**
 * Prepares a page for the Fios site before its first document load: the shared store finder the lineup reader calls, then the document preparation. Each
 * installs once per page, so a repeat on a page already prepared is a no-op.
 * @param page - The Puppeteer page to prepare.
 */
async function prepareFiosPage(page: Page): Promise<void> {

  await installReduxStoreFinder(page);
  await installOncePerPage(page, FIOS_OPT_OUT_INSTALL_KEY, async () => withEvaluateBound(() => page.evaluateOnNewDocument(prepareFiosDocument, FIOS_SITE_HOST)));
}

/**
 * In-page lineup reader. Asks the shared store finder for the react-redux store under the application's root, and reads the guide's catalog, the account's
 * entitlements and the session's in-home flag from its state. Answers null until the finder, the mount, the store, a non-empty catalog and the entitlement list
 * all exist, which is what the caller's poll waits through while the application boots. The site fetches the entitlement list after its bootup lands, so the
 * flag the read takes beside the list is the one this load's bootup set.
 *
 * This function crosses the page.evaluate boundary by source serialization, so it is self-contained: it references only the page's document and window globals
 * and the finder that prepareFiosPage installed. Exported so unit tests can run it against a synthetic root.
 * @returns The lineup rows, the entitlements and the in-home flag, or null when the store does not hold them yet.
 */
export function readFiosLineup(): Nullable<FiosLineupRead> {

  const finding = window.__prismcastFindReduxStore?.(document.getElementById("root")) ?? null;
  const state = finding?.store?.getState();
  const guide = state?.["guide"] as { catalog?: unknown; subscribedChannels?: { entitlement?: unknown } } | undefined;
  const startup = state?.["startup"] as { bootup?: { inHome?: unknown } } | undefined;
  const catalog = guide?.catalog;
  const entitlement = guide?.subscribedChannels?.entitlement;

  if(!Array.isArray(catalog) || (catalog.length === 0) || !Array.isArray(entitlement)) {

    return null;
  }

  // Signs and names carry stray padding and doubled spaces in the guide's data, so each is trimmed and its internal whitespace collapsed to one space.
  const collapse = (text: string | undefined): string => (text ?? "").trim().replace(/\s+/g, " ");

  // The site matches a station to the first entitlement entry carrying its id, so a later entry for an id already read is passed over, and an entry's rights code
  // reads as none unless it is a number.
  const entitled: FiosEntitlement[] = [];
  const seen = new Set<string>();

  for(const entry of entitlement as { cr?: unknown; id?: string }[]) {

    const id = entry.id ?? "";

    if(seen.has(id)) {

      continue;
    }

    seen.add(id);
    entitled.push({ cr: (typeof entry.cr === "number") ? entry.cr : null, id });
  }

  return {

    entitled,

    // The site reads its session as in the home when the bootup's flag is truthy, so a missing flag reads as out of the home.
    inHome: Boolean(startup?.bootup?.inHome),
    rows: (catalog as FiosStoreRow[]).map((row) => ({

      hd: row.tags?.HD === "True",
      hdeNum: row.refChannels?.hdeNum ?? "",
      name: collapse(row.cNa),
      num: row.num ?? "",
      sId: row.sId ?? "",
      sign: collapse(row.cSign),
      tsId: row.tsId ?? ""
    }))
  };
}

/**
 * In-page reader of the stored session expiry, the expiry reader the session renewal declares. The site counts as signed in exactly when the tokens it keeps in
 * local storage carry an access token, and it writes the token's expiry as a local-time string in moment's "MM/DD/YYYY h:mm:ss a" form, its meridiem in lowercase.
 * Tokens that are missing, that do not parse, or that carry no access token read as no session, the site's own signed-out reading. An access token whose expiry
 * is not in that form throws instead, because a session is held and a format this reader does not know is a fault to retry rather than a sign-out. The expiry is
 * built from its components in the page's own zone, the zone the site wrote it in, rather than through the engine's implementation-defined parse of the string.
 *
 * This function crosses the page.evaluate boundary by source serialization, so it is self-contained: it references only the page's window global. Exported so unit
 * tests can run it against a stub window.
 * @returns The stored expiry in epoch milliseconds, or null when the page holds no session.
 * @throws Error when an access token is held but its expiry cannot be read.
 */
export function readFiosSessionExpiry(): Nullable<number> {

  const stored = window.localStorage.getItem("ls.tokens");

  if(stored === null) {

    return null;
  }

  let tokens: unknown;

  try {

    tokens = JSON.parse(stored);
  } catch {

    return null;
  }

  const session = ((typeof tokens === "object") && (tokens !== null)) ? tokens as { accessToken?: unknown; tokenExpiry?: unknown } : {};

  if(!session.accessToken) {

    return null;
  }

  const parts = (typeof session.tokenExpiry === "string") ? /^(\d{2})\/(\d{2})\/(\d{4}) (\d{1,2}):(\d{2}):(\d{2}) ([ap]m)$/i.exec(session.tokenExpiry) : null;

  if(!parts) {

    throw new Error("The Fios TV session's stored expiry " + JSON.stringify(session.tokenExpiry ?? null) + " is not in the form the site writes.");
  }

  const [ , month, day, year, hour, minute, second, meridiem ] = parts;
  const hourOfDay = (Number(hour) % 12) + ((meridiem?.toLowerCase() === "pm") ? 12 : 0);

  return new Date(Number(year), Number(month) - 1, Number(day), hourOfDay, Number(minute), Number(second)).getTime();
}

/**
 * Reads the lineup through the in-page reader on the render cadence until it answers, through the shared guide wait: on a tune for the video timeout, ending with
 * the tune's stream, and on a background read while the guide makes progress, up to the walk's budget.
 * @param page - The Puppeteer page on the Fios guide.
 * @returns The lineup, or null when the wait gave up before the store held it.
 * @throws The read's own failure, and the stream's or the page's end.
 */
async function readLineup(page: Page): Promise<Nullable<FiosLineupRead>> {

  try {

    return await waitOnGuide({ describe: "the Fios TV guide's lineup", page, ready: untilRead({ cadenceMs: RENDER_CADENCE_MS,
      read: async (): Promise<Nullable<FiosLineupRead>> => evaluateWithAbort(page, readFiosLineup), until: (read): boolean => read !== null }) });
  } catch(error) {

    if(!isPageWaitError(error)) {

      throw error;
    }

    return null;
  }
}

/**
 * Reads the stations the site plays in this session out of a lineup read, by the site's own rule: an entitled station plays when its rights code is one the
 * session's place plays at. An entitlement with no numeric code counts as playable, so a change in the shape of the site's data lists what the entitlement alone
 * lists rather than emptying the lineup.
 * @param read - The lineup read.
 * @returns The ids of the stations the site plays here.
 */
function playableStations(read: FiosLineupRead): Set<string> {

  const rights = read.inHome ? IN_HOME_RIGHTS : OUT_OF_HOME_RIGHTS;

  return new Set(read.entitled.filter(({ cr }) => (cr === null) || rights.has(cr)).map(({ id }) => id));
}

/**
 * Fills a draft of the channel cache from one lineup read, folding the guide's rows into one channel per station group. Only rows whose station the account is
 * entitled to are kept, and each channel carries whether the site plays it in this session, which is the playability of its channel row's station: the tune
 * clicks that row, so a group whose channel row the site refuses here is not playable though an SD partner of it plays. The caller commits the draft, which
 * replaces the lineup whole, because every read is the account's whole lineup; a fold that yields no channel leaves the draft empty, and an empty draft never
 * commits, so a read that came back without the account's entitlements never wipes the lineup the cache holds. The tune path and discovery share this one rule.
 *
 * The fold: rows sharing a station id are one station, its rows in lineup order, and a station carrying an HD row is an HD station. A group is an HD station with
 * every SD station that names one of its rows through its HD-row number (by numeric value, "600" naming "0600") or shares its bare sign, the sign without its HD
 * marker. An SD station joins at most one group: its HD-row link first, and a bare-sign match only when it names no HD row. A station with no partner is a group
 * of its own. A group's channel row is its own station's first HD row, else its first row, and its name and selector are its SD partner's sign when it has one,
 * else the channel row's sign, the HD marker removed. Groups ending with the same name each take their full guide name instead, marker removed. An
 * entry whose selector is a broadcast network and a station's call letters is a local affiliate: it carries the network as its affiliate and as its name, and
 * keeps the sign as its selector, so the browse modal matches it to the network's own catalog entry.
 *
 * Keys: every entry is filed under its normalized selector, written for every entry ahead of any member key, and then under each member row's lowercased sign and
 * number, a member key already filed staying with the first entry in lineup order. Writing the selectors first is also what keeps the map's entry order the
 * groups' lineup order, which the affiliate match in findFiosEntry reads.
 * @param read - The lineup read.
 * @param target - The draft the fold fills and marks complete.
 */
function populateFiosCache(read: FiosLineupRead, target: ProviderChannelCacheTarget<FiosChannelEntry>): void {

  const entitled = new Set(read.entitled.map(({ id }) => id));
  const playable = playableStations(read);
  const stations = new Map<string, FiosStation>();

  for(const row of read.rows.filter((candidate) => entitled.has(candidate.tsId))) {

    const station = stations.get(row.tsId);

    if(station) {

      station.push(row);
    } else {

      stations.set(row.tsId, [row]);
    }
  }

  const stationRows = Array.from(stations.values());
  const hdStations = stationRows.filter((rows) => rows.some((row) => row.hd));
  const hdStationByNumber = new Map<number, FiosStation>();

  for(const rows of hdStations) {

    for(const row of rows) {

      if(!hdStationByNumber.has(Number(row.num))) {

        hdStationByNumber.set(Number(row.num), rows);
      }
    }
  }

  // Assign each SD station to at most one HD station's group: its own HD-row link first, then a shared bare sign when it names no HD row.
  const partnersOf = new Map<FiosStation, FiosStation[]>(hdStations.map((rows) => [ rows, [] ]));
  const joined = new Set<FiosStation>();

  for(const rows of stationRows.filter((station) => !station.some((row) => row.hd))) {

    const linked = rows.map((row) => (row.hdeNum.length > 0) ? hdStationByNumber.get(Number(row.hdeNum)) : undefined).find((station) => station !== undefined);
    const bareSigns = new Set(rows.map((row) => stripHdMarker(row.sign)));
    const group = linked ?? hdStations.find((station) => station.some((row) => bareSigns.has(stripHdMarker(row.sign))));

    if(group) {

      partnersOf.get(group)?.push(rows);
      joined.add(rows);
    }
  }

  // Each group's members, ordered by the position of its earliest row in the lineup, which is the lineup order every first-wins rule below reads.
  const position = new Map(read.rows.map((row, index) => [ row, index ]));
  const groups = stationRows.filter((rows) => !joined.has(rows)).map((rows) => ({ partners: partnersOf.get(rows) ?? [], rows }));
  const earliest = (group: (typeof groups)[number]): number => Math.min(...[ group.rows, ...group.partners ].flat().map((row) => position.get(row) ?? 0));

  groups.sort((a, b) => earliest(a) - earliest(b));

  // A group's own station is its HD station when it has one, so that station's first HD row is the channel row whatever else the group holds, even when the
  // station lists an SD row ahead of it.
  const folded = groups.map((group) => {

    const channelRow = group.rows.find((row) => row.hd) ?? group.rows[0];
    const partner = group.partners[0]?.[0];

    return { channelRow, members: [ group.rows, ...group.partners ].flat(), name: stripHdMarker((partner ?? channelRow).sign) };
  });

  // Groups ending with the same name each take their full guide name instead, names compared as normalized, since selectors resolve that way.
  const nameCounts = new Map<string, number>();

  for(const group of folded) {

    nameCounts.set(normalizeChannelName(group.name), (nameCounts.get(normalizeChannelName(group.name)) ?? 0) + 1);
  }

  const entries = folded.map((group) => {

    const selector = ((nameCounts.get(normalizeChannelName(group.name)) ?? 0) > 1) ? stripHdMarker(group.channelRow.name) : group.name;
    const words = selector.split(" ");
    const network = ((words.length === 2) && BROADCAST_NETWORKS.has((words[0] ?? "").toLowerCase()) && CALL_LETTERS.test(words[1] ?? "")) ?
      (words[0] ?? "").toUpperCase() : undefined;
    const entry: FiosChannelEntry = {

      discovered: { ...(network ? { affiliate: network } : {}), channelSelector: selector, name: network ?? selector, stationId: group.channelRow.tsId },
      num: group.channelRow.num,
      playable: playable.has(group.channelRow.tsId),
      sId: group.channelRow.sId,
      tsId: group.channelRow.tsId
    };

    return { entry, members: group.members };
  });

  for(const { entry } of entries) {

    target.map.set(normalizeChannelName(entry.discovered.channelSelector), entry);
  }

  for(const { entry, members } of entries) {

    for(const key of members.flatMap((row) => [ row.sign.toLowerCase(), row.num ])) {

      if((key.length > 0) && !target.map.has(key)) {

        target.map.set(key, entry);
      }
    }
  }

  // The read covered the account's whole lineup, so the draft holds it complete.
  target.markComplete();
}

/**
 * Resolves a channel selector against the cache, in order: the normalized selector; the selector without its HD marker; digits alone against channel numbers by
 * numeric value; and, for a selector matching no key, the local affiliate whose network the selector names, the first in lineup order winning. The affiliate
 * match comes last so an exact sign always wins over a network name.
 * @param channelSelector - The channel selector.
 * @returns The cached channel, or undefined when nothing matches.
 */
function findFiosEntry(channelSelector: string): FiosChannelEntry | undefined {

  const normalized = normalizeChannelName(channelSelector);
  const direct = fiosCache.map.get(normalized) ?? fiosCache.map.get(normalizeChannelName(stripHdMarker(channelSelector)));

  if(direct) {

    return direct;
  }

  if(/^\d+$/.test(channelSelector)) {

    for(const [ key, entry ] of fiosCache.map) {

      if(/^\d+$/.test(key) && (Number(key) === Number(channelSelector))) {

        return entry;
      }
    }
  }

  return dedupeCacheEntries(fiosCache.map.values()).find((entry) => entry.discovered.affiliate?.toLowerCase() === normalized);
}

/**
 * In-page close of every dialog open over the guide, through each dialog's own close button. No program card is open before the cell click, so every dialog on
 * screen then is one the tune has to clear, the site's own prompts above all.
 * @returns How many dialogs it clicked closed.
 */
function closeFiosDialogs(): number {

  let closed = 0;

  for(const dialog of Array.from(document.querySelectorAll(".modal.show .modal-dialog"))) {

    const close = dialog.querySelector<HTMLElement>(".btn-close");

    if(close) {

      close.click();
      closed++;
    }
  }

  return closed;
}

/**
 * In-page check for an open dialog over the guide.
 * @returns True while a dialog is shown.
 */
function isFiosDialogOpen(): boolean {

  return document.querySelector(".modal.show") !== null;
}

/**
 * Builds the selector of a channel's guide row from the row's service id, quoted so any value reads as one attribute value.
 * @param sId - The row's service id.
 * @returns The row's selector.
 */
function fiosRowSelector(sId: string): string {

  return ROW_SELECTOR + "[data-attr=" + JSON.stringify(sId) + "]";
}

/**
 * In-page scroll of a channel's guide row into view, which is what makes the guide render the row's program cells. The row is looked up again here rather than
 * handed over from the wait that found it, so a row the guide has re-rendered since is the one scrolled.
 * @param rowSelector - The row's selector.
 */
function scrollFiosRowIntoView(rowSelector: string): void {

  document.querySelector(rowSelector)?.scrollIntoView({ behavior: "instant", block: "center" });
}

/**
 * In-page click on a channel's current program cell, the row's first, which opens the program card.
 * @param rowSelector - The row's selector.
 * @returns True when the cell was there to click.
 */
function clickFiosProgramCell(rowSelector: string): boolean {

  const cell = document.querySelector<HTMLElement>(rowSelector + " .schedule-prog");

  cell?.click();

  return cell !== null;
}

/**
 * In-page read of the program card, in this order within one read: a Watch now button on the card, which it clicks; the player, already mounted; and a card
 * refusing the channel, with its first line. The order is what lets a card whose synopsis happens to read "unavailable" still tune.
 * @returns The card's state, or null while the screen shows none of them.
 */
function advanceFiosProgramCard(): Nullable<FiosCardState> {

  const watch = Array.from(document.querySelectorAll<HTMLElement>(".modal-dialog button")).find((button) => button.textContent.trim().toLowerCase() === "watch now");

  if(watch) {

    watch.click();

    return { kind: "watch" };
  }

  if(document.querySelector("#palVideoElement")) {

    return { kind: "player" };
  }

  for(const dialog of Array.from(document.querySelectorAll<HTMLElement>(".modal-dialog"))) {

    const text = dialog.innerText;

    if(/in home only|not subscribed|unavailable/i.test(text)) {

      return { kind: "refused", line: text.split("\n").map((line) => line.trim()).find((line) => line.length > 0) ?? "" };
    }
  }

  return null;
}

/**
 * In-page check for the mounted player.
 * @returns True once the player's video element exists.
 */
function isFiosPlayerMounted(): boolean {

  return document.querySelector("#palVideoElement") !== null;
}

/**
 * Fios TV guide strategy: reads the lineup from the store and repopulates the cache, resolves the channel, closes any dialog over the guide and waits for it to
 * clear, waits for the channel's row and scrolls it into view, waits for its current program cell and clicks it, then clicks Watch now on the card and waits for
 * the player. A card refusing the channel fails the tune at once with the card's own first line, and every wait that reaches its ceiling fails the tune with a
 * reason naming the step.
 * @param page - The Puppeteer page on the Fios guide.
 * @param profile - The resolved site profile with a non-null channelSelector.
 * @returns Result object with success status and optional failure reason.
 */
async function fiosGuideStrategy(page: Page, profile: ChannelSelectionProfile): Promise<ChannelSelectorResult> {

  const channelName = profile.channelSelector;

  try {

    await waitOnGuide({ describe: "the Fios TV guide's first rows", page, ready: untilSelector(page, ROW_SELECTOR) });
  } catch {

    return { guideUnavailable: true, reason: "Fios TV guide did not load.", success: false };
  }

  // The read fills a draft taken as it begins, and its commit replaces the lineup the cache holds.
  const draft = fiosCache.refresh();
  const lineup = await readLineup(page);

  if(!lineup) {

    return { guideUnavailable: true, reason: "Fios TV guide loaded but its lineup could not be read.", success: false };
  }

  populateFiosCache(lineup, draft);
  draft.commit();

  LOG.debug("tuning:fios", "Lineup read: %s rows, %s entitled stations, %s playable here.", lineup.rows.length, lineup.entitled.length,
    playableStations(lineup).size);

  const entry = findFiosEntry(channelName);

  if(!entry) {

    logAvailableChannels({

      availableChannels: fiosCache.discovered().map((channel) => channel.channelSelector).toSorted(),
      channelName,
      guideUrl: FIOS_GUIDE_URL,
      presetSuffix: "-fios",
      providerName: "Fios TV"
    });

    return { reason: "Channel \"" + channelName + "\" not found in Fios TV guide.", success: false };
  }

  LOG.debug("tuning:fios", "Resolved %s to guide row %s (number %s).", channelName, entry.sId, entry.num);

  // The app opens no program card while a dialog is up, and none is open yet, so every dialog over the guide is one the tune closes through its own close button,
  // the site's default-channel prompt above all, before waiting for the guide to clear.
  const closed = await evaluateWithAbort(page, closeFiosDialogs);

  if(closed > 0) {

    LOG.debug("tuning:fios", "Closed %s dialogs over the guide before selecting %s.", closed, channelName);
    logAutoDismiss("modal", { selector: ".modal.show .modal-dialog .btn-close" });
  }

  const dialog = await pollUntil({ cadenceMs: MODAL_CLEAR_CADENCE_MS, ceilingMs: MODAL_CLEAR_CEILING_MS,
    read: async (): Promise<boolean> => evaluateWithAbort(page, isFiosDialogOpen), until: (open): boolean => !open });

  if(dialog.value) {

    return { reason: "A Fios TV dialog stayed open over the guide, so the program for " + channelName + " could not be selected.", success: false };
  }

  // The guide mounts its rows in batches as it renders, so a channel's row can arrive well after the first rows do, and the browser signals its insertion.
  const rowSelector = fiosRowSelector(entry.sId);

  try {

    await waitOnGuide({ describe: "the Fios TV guide's row for " + channelName, page, ready: untilSelector(page, rowSelector) });
  } catch {

    return { reason: "Fios TV guide never rendered the row for " + channelName + " at channel " + entry.num + ".", success: false };
  }

  await evaluateWithAbort(page, scrollFiosRowIntoView, [rowSelector]);

  // The scroll is what makes the guide render the row's program cells, so the click waits for the first of them the same way.
  const noProgram = "Fios TV guide never rendered the current program for " + channelName + ".";

  try {

    await page.waitForSelector(rowSelector + " .schedule-prog", { timeout: CONFIG.streaming.videoTimeout });
  } catch {

    return { reason: noProgram, success: false };
  }

  if(!await evaluateWithAbort(page, clickFiosProgramCell, [rowSelector])) {

    return { reason: noProgram, success: false };
  }

  LOG.debug("tuning:fios", "Clicked the current program cell for %s.", channelName);

  const card = await pollUntil({ cadenceMs: CARD_CADENCE_MS, ceilingMs: CARD_CEILING_MS,
    read: async (): Promise<Nullable<FiosCardState>> => evaluateWithAbort(page, advanceFiosProgramCard), until: (state): boolean => state !== null });
  const state = card.value;

  switch(state?.kind) {

    case "player": {

      return { success: true };
    }

    case "refused": {

      return { reason: "Fios TV refused " + channelName + ": " + state.line + ".", success: false };
    }

    case "watch": {

      LOG.debug("tuning:fios", "Clicked Watch now for %s.", channelName);

      break;
    }

    default: {

      return { reason: "Selecting the current program for " + channelName + " on Fios TV opened no program card.", success: false };
    }
  }

  const player = await pollUntil({ cadenceMs: CARD_CADENCE_MS, ceilingMs: CARD_CEILING_MS,
    read: async (): Promise<boolean> => evaluateWithAbort(page, isFiosPlayerMounted), until: (mounted): boolean => mounted });

  if(!player.value) {

    return { reason: "Fios TV accepted Watch now for " + channelName + " but no player mounted.", success: false };
  }

  return { success: true };
}

/**
 * Discovers the account's subscribed Fios TV channels the site plays in this session, reading the guide on every call: waits for the guide's rows on the page
 * the walk already loaded, reads the lineup and folds it into a draft of the cache, every entitled channel included, and answers the channels the site plays
 * here, which the walk commits only while its page is still open. A walk its caller stopped leaves the lineup the cache holds in place, and so does a read that
 * never answers or whose fold lists no channel the site plays here, which returns an empty list for the next walk to try again.
 * @param page - The Puppeteer page on the Fios guide.
 * @returns The discovered channels the site plays here, and whether they are the whole lineup.
 */
async function discoverFiosChannels(page: Page): Promise<GuideLineup> {

  return walkIntoDraft({

    cache: fiosCache,
    listeners: () => ({}),
    page,
    walk: async (draft): Promise<DiscoveredChannel[]> => {

      try {

        await waitOnGuide({ describe: "the Fios TV guide's first rows", page, ready: untilSelector(page, ROW_SELECTOR) });
      } catch {

        return [];
      }

      const lineup = await readLineup(page);

      if(!lineup) {

        return [];
      }

      LOG.debug("tuning:fios", "Discovery read: %s rows, %s entitled stations, %s playable here.", lineup.rows.length, lineup.entitled.length,
        playableStations(lineup).size);

      populateFiosCache(lineup, draft);

      return listPlayable(draft.map.values());
    }
  });
}

export const fiosProvider: ProviderModule = {

  // The selector marks the signed-out site's header Sign In button, which a signed-in page does not carry.
  authWallIndicators: { hosts: ["secure.verizon.com"], selectors: ["#signInDiv .signInButton"] },
  discoverChannels: discoverFiosChannels,
  getCachedChannels: cachedFiosChannels,
  guideUrl: FIOS_GUIDE_URL,
  label: "Fios TV",
  noDirectTuneOptimization: true,

  // Profile for Fios TV (tv.verizon.com/watch/guide). The guide's lineup comes from the application's store, and a tune clicks the channel's current program in the
  // guide and Watch now on its card, after which the player covers the viewport. Extends fullscreenApi: the player exposes the JavaScript fullscreen API on its
  // video element. Its pages load the plain way everywhere, because the strategy's prepare hook readies each page before it loads.
  profile: {

    category: "multiChannel",
    channelSelection: { strategy: "fiosGuide" },
    description: "Verizon Fios TV with guide-based channel selection. Set Channel Selector to the call sign as the guide shows it (e.g., CNN, FOXNEWS, ESPN).",
    extends: "fullscreenApi",
    summary: "Fios TV (guide, needs selector)"
  },
  profileName: "fiosTV",

  // The site renews its short-lived sign-in token only from an open page of its own, so the scheduler opens the home page shortly before the stored expiry and
  // holds it until the expiry moves forward.
  sessionRenewal: { holdMs: FIOS_RENEWAL_HOLD_MS, leadMs: FIOS_RENEWAL_LEAD_MS, readExpiry: readFiosSessionExpiry, url: FIOS_HOME_URL },
  slug: "fios",
  strategy: {

    clearCache: fiosCache.clear,
    execute: fiosGuideStrategy,
    prepare: prepareFiosPage
  },
  strategyName: "fiosGuide"
};
