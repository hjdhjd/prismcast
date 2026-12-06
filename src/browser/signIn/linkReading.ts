/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * linkReading.ts: The network reading of a channel website's TV provider link for PrismCast.
 */

import type { HTTPResponse, Page } from "puppeteer-core";
import type { LoginVerdict, Nullable } from "../../types/index.ts";
import { isPlainObject, ownEntry } from "../../utils/index.ts";
import type { Clock } from "homebridge-plugin-utils";

/* A channel website's page cannot always say whether the site is linked to a TV provider: a linked page can keep its link control in view, and an unlinked one can
 * play a preview. The site's own network answers can, for the families of TV Everywhere platform whose recorded answers tell a linked page from an unlinked page
 * and from a preview, and for those whose recorded answers arrive only once a provider's login has completed, so this module reads those answers. Each family's
 * reader is one pure function over one answer's method, status, host, path and body, with the instant it arrived, and answers confirmed, logged out or nothing:
 *
 * - Adobe's REST profiles answer: a regular profile that has not yet expired confirms, and a profiles object holding no regular profile reads logged out. A
 *   profile's start is never read, since a fresh profile can arrive a few milliseconds before its own start.
 * - Adobe's REST authorize answer: an authorized decision naming a provider confirms, and a temporary pass's decision, which a preview receives, decides nothing.
 * - Adobe's classic authorize answer: a provider id other than a temporary pass's confirms. A page that makes no such call proves nothing, so the absence of
 *   one reads nothing.
 * - Adobe's classic session answer: a sign-in token in a body that names no temporary pass confirms, and nothing else decides.
 * - Food Network's own platform: its user answer confirms when the account is signed in through a TV provider and reads logged out when it is anonymous, and its
 *   partners answer confirms when it names a TV provider partner and reads logged out when it names none. That platform's other sites answer under hosts no
 *   recording shows, so they read nothing.
 *
 * Every other answer reads nothing, Adobe's REST sessions answer among them, since it names the provider as soon as a picker's tile is clicked, before any link
 * takes. Adobe's classic session answer is read where that one is not: it arrives once the provider's login has completed, carrying the token that login
 * issued, and no recorded signed-out load sent the call, so its family confirms on the token and never reads logged out. Viewlift's family and Fox One's have no
 * reader on purpose. Viewlift's entitlement answer tells nothing apart: a preview answers it as a linked page does, and a page that just linked can still answer
 * it as an unlinked one does, so the sites it serves read through Adobe's answers instead. Fox One's entitlement answers have no recorded unlinked body to tell
 * a linked one from, so Fox One confirms its link through its guide read.
 *
 * Each family declares what its confirmation says. Adobe's REST profiles answer and its classic session answer say the provider's login took, which comes
 * before the site uses the link, while an authorize answer, the classic authorize answer and Food Network's own answers are the site itself using its link.
 *
 * An authorize answer says one thing more, apart from the link: a decision the TV provider refused with its own denial says the site is linked and the TV
 * provider's plan does not include the channel the page asked for. That refusal is no link verdict, so no family reads it, and it is read by a reading of its own
 * beside the authorize family, which a failed tune's classification answers with the plan's refusal rather than with the site's link.
 *
 * The watch puts the readers on a page and on each window the page opens that its caller hands it, through Puppeteer's response event. It reads an answer's body
 * only when a family names the answer's method, status, host and path, and a body it cannot read gives no reading. It keeps every deciding reading with the
 * watch clock's monotonic reading as its answer arrived, and answers the latest, or the latest that arrived after a given instant, a reading of the same clock,
 * so a caller that acted at an instant reads only what the site answered since. A family reads an answer against the time of day it arrived instead, since an
 * answer's own expiry is a time of day. It answers as well whether an answer, or one that arrived after a given instant, shows the site itself using
 * its link: a confirmed reading of a family whose confirmation is that use. Apart from those readings it keeps, for every authorize answer, whether the answer
 * refused the channel under the TV provider's denial, with the instant it arrived, and answers whether the latest authorize answer, or the latest that arrived
 * after a given instant, did, so a later answer authorizing the channel stands over an earlier refusal.
 *
 * A stream's establishment tune of a channel website's site source runs the watch on its page from before its navigation, and the page's entry here answers
 * that watch's latest reading, and whether its latest authorize answer after an instant refused the channel, whenever it is read: the failed tune's
 * classification reads each inside the playback initialization, so a page whose own answer confirmed its link is never marked at its link control and a channel
 * the plan refuses fails with that reason, and the play reads the latest reading once the tune has played, so a confirmed answer verifies the site. The watch
 * stops when the establishment ends, the entry keeping its last readings for the life of the page, so no answer of a stream's later hours decides anything.
 */

/**
 * What a family reader reads an answer as: the site's TV provider link confirmed, or the site logged out of it.
 */
export type LinkVerdict = Exclude<LoginVerdict, "unconfirmed">;

/**
 * One answer a page received, as a family reader reads it.
 */
export interface LinkAnswer {

  // The instant the answer arrived, in epoch milliseconds on the reading's clock, which an answer's own expiry is read against.
  readonly arrivedAt: number;

  // The answer's body, as text.
  readonly body: string;

  // The host of the answer's address, with its port when the address names one.
  readonly host: string;

  // The method of the request the answer answers.
  readonly method: string;

  // The path of the answer's address, without its query.
  readonly path: string;

  // The answer's HTTP status.
  readonly status: number;
}

/**
 * A deciding reading the watch keeps: what an answer read as, and the instant that answer arrived.
 */
export interface LinkReading {

  // The watch clock's monotonic reading as the answer arrived, which the watch compares with a caller's cutoff read on the same clock, so a step of the time
  // of day moves no answer across it.
  readonly arrivedAt: number;

  // What the answer read as.
  readonly verdict: LinkVerdict;
}

/**
 * A watch over a page's answers and the answers of each window it follows: the latest deciding reading, whether an answer shows the site itself using its link,
 * and whether the latest authorize answer refused the channel under the TV provider's denial. Each instant a caller hands it is the watch clock's monotonic
 * reading.
 */
export interface LinkWatch extends Disposable {

  // Puts the watch on a window the watched page opened, so its answers count as the page's own.
  readonly follow: (window: Page) => void;

  // The latest deciding reading, or the latest whose answer arrived after an instant, or null when none decided.
  readonly latest: (after?: number) => Nullable<LinkReading>;

  // Whether the latest authorize answer, or the latest that arrived after an instant, refused the channel under the TV provider's denial, false when no such
  // answer arrived. A refusal is never a deciding reading, so it moves neither latest nor used.
  readonly refused: (after?: number) => boolean;

  // Takes the watch off every page it is on, so nothing arriving afterward is read. A no-op on repeat.
  readonly stop: () => void;

  // Whether an answer, or one that arrived after an instant, shows the site itself using its link: a confirmed reading of a family whose confirmation is that
  // use. Adobe's REST profiles answer and its classic session answer never do alone, since each says only that the provider's login took.
  readonly used: (after?: number) => boolean;
}

// What the watch reads of an answer before its body: everything a family names it by.
type LinkAnswerHead = Omit<LinkAnswer, "arrivedAt" | "body">;

/**
 * A family of TV Everywhere answers: what its confirmation shows, the answers it names, and its reading of one.
 */
interface LinkFamily {

  // What a confirmed reading of the family shows: the provider's login taking, which comes before the site uses its link, or the site itself using its link.
  readonly confirms: "login" | "use";

  // Whether the family names an answer by its method, status, host and path, the one test the watch reads before it reads a body.
  readonly names: (head: LinkAnswerHead) => boolean;

  // The family's reading of an answer it names.
  readonly read: (answer: LinkAnswer) => Nullable<LinkVerdict>;
}

// The hosts Adobe's REST answers arrive from.
const ADOBE_HOSTS = [ "api.auth.adobe.com", "sp.auth.adobe.com" ];

// The host Adobe's classic answers arrive from, and the paths of its authorize answer and its session answer.
const ADOBE_CLASSIC_HOST = "sp.auth.adobe.com";
const ADOBE_CLASSIC_PATH = "/adobe-services/shortAuthorize";
const ADOBE_CLASSIC_SESSION_PATH = "/adobe-services/session";

// The host Food Network's own platform answers from.
const FOOD_NETWORK_HOST = "us1-prod-direct.watch.foodnetwork.com";

// The word that opens the provider id a temporary pass carries, which a preview is authorized under, written in lower case and holding no markup character.
const TEMP_PASS_WORD = "temppass";

// A provider id a temporary pass carries, read from the id's start without regard to case.
const TEMP_PASS = new RegExp("^" + TEMP_PASS_WORD, "i");

// The sign-in method a Food Network account linked through a TV provider lists.
const FOOD_NETWORK_PROVIDER_LOGIN = "gauth";

/**
 * Parses an answer's body as JSON, reading a body that is no JSON as nothing.
 * @param body - The body.
 * @returns The parsed value, or undefined when the body is no JSON.
 */
function parseBody(body: string): unknown {

  try {

    return JSON.parse(body) as unknown;
  } catch {

    return undefined;
  }
}

/**
 * Reads the value a parsed body holds at a path of keys, through its plain objects' own entries alone, so a key naming a member every object inherits reads
 * nothing.
 * @param value - The parsed body, or a value inside it.
 * @param keys - The keys of the path, outermost first.
 * @returns The value at the path, or undefined when the body holds none there.
 */
function valueAt(value: unknown, ...keys: readonly string[]): unknown {

  let current = value;

  for(const key of keys) {

    if(!isPlainObject(current)) {

      return undefined;
    }

    current = ownEntry(current, key);
  }

  return current;
}

/**
 * Reads whether a provider id names a TV provider: a non-empty id that is no temporary pass's.
 * @param mvpd - The id an answer carries.
 * @returns True when the id names a TV provider.
 */
function namesProvider(mvpd: unknown): boolean {

  return (typeof mvpd === "string") && (mvpd.trim().length > 0) && !TEMP_PASS.test(mvpd.trim());
}

/**
 * Adobe's REST profiles answer, GET at an Adobe REST host on /api/v2/<requestor>/profiles with or without /<mvpd> after it. A profile of type regular whose
 * notAfter is later than the instant the answer arrived confirms, and a profiles object holding no regular profile reads logged out, as an unlinked page and a
 * preview each answer it. A regular profile past its notAfter decides nothing. Its confirmation says the provider's login took, ahead of the site's own calls
 * that use the link.
 */
const ADOBE_PROFILES: LinkFamily = {

  confirms: "login",
  names: ({ host, method, path, status }) => ADOBE_HOSTS.includes(host) && (method === "GET") && (status === 200) &&
    /^\/api\/v2\/[^/]+\/profiles(\/[^/]+)?$/.test(path),
  read: ({ arrivedAt, body }) => {

    const profiles = valueAt(parseBody(body), "profiles");

    if(!isPlainObject(profiles)) {

      return null;
    }

    const regular = Object.values(profiles).filter((profile) => valueAt(profile, "type") === "regular");

    if(regular.length === 0) {

      return "loggedOut";
    }

    return regular.some((profile) => Number(valueAt(profile, "notAfter")) > arrivedAt) ? "confirmed" : null;
  }
};

/**
 * Adobe's REST authorize answer, POST at an Adobe REST host on /api/v2/<requestor>/decisions/authorize/<mvpd>. A decision authorized under a provider id that is
 * no temporary pass's confirms, and nothing else decides, since a preview is authorized under a temporary pass and an unlinked page makes no such call. Its
 * confirmation is the site using its link.
 */
const ADOBE_AUTHORIZE: LinkFamily = {

  confirms: "use",
  names: ({ host, method, path, status }) => ADOBE_HOSTS.includes(host) && (method === "POST") && (status === 200) &&
    /^\/api\/v2\/[^/]+\/decisions\/authorize\/[^/]+$/.test(path),
  read: ({ body }) => {

    const decisions = valueAt(parseBody(body), "decisions");
    const authorizes = (decision: unknown): boolean => (valueAt(decision, "authorized") === true) && namesProvider(valueAt(decision, "mvpd"));

    return (Array.isArray(decisions) && decisions.some(authorizes)) ? "confirmed" : null;
  }
};

// The error code Adobe's REST authorize answer carries on a decision the TV provider itself refused: the TV provider's denial of the channel, which its plan does
// not include.
const PROVIDER_DENIAL = "authorization_denied_by_mvpd";

/**
 * Reads whether an answer is the TV provider's refusal of the channel a page asked for: an answer the authorize family names, holding a decision refused under a
 * TV provider whose error code is the TV provider's own denial, and no authorized decision. Any other answer reads nothing, a refusal under another code or
 * carrying no error among them, since only the TV provider's denial says the plan is why. The refusal is apart from the family's link reading, which reads every
 * refused decision as nothing, so a refusal never marks or confirms a link.
 * @param answer - The answer, with the instant it arrived.
 * @returns True when the answer refused the channel under the TV provider's denial.
 */
export function readPlanRefusal(answer: LinkAnswer): boolean {

  if(!ADOBE_AUTHORIZE.names(answer)) {

    return false;
  }

  const decisions = valueAt(parseBody(answer.body), "decisions");

  if(!Array.isArray(decisions) || decisions.some((decision) => valueAt(decision, "authorized") === true)) {

    return false;
  }

  return decisions.some((decision) => (valueAt(decision, "authorized") === false) && namesProvider(valueAt(decision, "mvpd")) &&
    (valueAt(decision, "error", "code") === PROVIDER_DENIAL));
}

/**
 * Adobe's classic authorize answer, POST on the classic host's shortAuthorize, whose XML body carries the provider id in its mvpdId element. An id that is no
 * temporary pass's confirms, and nothing else decides, since an unlinked page makes no such call. Its confirmation is the site using its link.
 */
const ADOBE_CLASSIC: LinkFamily = {

  confirms: "use",
  names: ({ host, method, path, status }) => (host === ADOBE_CLASSIC_HOST) && (method === "POST") && (status === 200) && (path === ADOBE_CLASSIC_PATH),
  read: ({ body }) => namesProvider(/<mvpdId(?:\s[^>]*)?>([^<]*)<\/mvpdId>/.exec(body)?.[1]) ? "confirmed" : null
};

/**
 * Adobe's classic session answer, POST on the classic host's session path, whose XML body holds the sign-in token in its authnToken element. A site's tab
 * receives it once a provider's login completes in the window the provider's tile opened. A token holding text confirms when the body names no temporary pass,
 * and nothing else decides. The token's own layout is never read: a temporary pass is read by its word anywhere in the body, which finds it as the token's
 * text or inside its escaped markup alike, since the word holds no markup character. Its confirmation says the provider's login took and never the site's use
 * of the link, since the answer arrives as that login completes, ahead of the classic authorize answer a page sends once it starts a video.
 */
const ADOBE_CLASSIC_SESSION: LinkFamily = {

  confirms: "login",
  names: ({ host, method, path, status }) => (host === ADOBE_CLASSIC_HOST) && (method === "POST") && (status === 200) && (path === ADOBE_CLASSIC_SESSION_PATH),
  read: ({ body }) => {

    const token = /<authnToken(?:\s[^>]*)?>([^<]*)<\/authnToken>/.exec(body)?.[1] ?? "";

    return ((token.trim().length > 0) && !body.toLowerCase().includes(TEMP_PASS_WORD)) ? "confirmed" : null;
  }
};

/**
 * Food Network's user answer, GET on its platform's host at /users/me, which each page load asks. An account that is not anonymous and lists the TV provider
 * sign-in among its sign-in methods confirms, an anonymous one reads logged out, and an account signed in some other way decides nothing. Its confirmation is
 * the site using its link.
 */
const FOOD_NETWORK_USER: LinkFamily = {

  confirms: "use",
  names: ({ host, method, path, status }) => (host === FOOD_NETWORK_HOST) && (method === "GET") && (status === 200) && (path === "/users/me"),
  read: ({ body }) => {

    const attributes = valueAt(parseBody(body), "data", "attributes");
    const anonymous = valueAt(attributes, "anonymous");
    const methods = valueAt(attributes, "authProviders");

    if(anonymous === true) {

      return "loggedOut";
    }

    return ((anonymous === false) && Array.isArray(methods) && methods.includes(FOOD_NETWORK_PROVIDER_LOGIN)) ? "confirmed" : null;
  }
};

/**
 * Food Network's partners answer, GET on its platform's host at /users/me/partners. An entry of type partner with a name confirms, an empty list reads logged
 * out, and a list holding no named partner decides nothing. Its confirmation is the site using its link.
 */
const FOOD_NETWORK_PARTNERS: LinkFamily = {

  confirms: "use",
  names: ({ host, method, path, status }) => (host === FOOD_NETWORK_HOST) && (method === "GET") && (status === 200) && (path === "/users/me/partners"),
  read: ({ body }) => {

    const partners = valueAt(parseBody(body), "data");
    const named = (entry: unknown): boolean => {

      const name = valueAt(entry, "attributes", "name");

      return (valueAt(entry, "type") === "partner") && (typeof name === "string") && (name.trim().length > 0);
    };

    if(!Array.isArray(partners)) {

      return null;
    }

    if(partners.length === 0) {

      return "loggedOut";
    }

    return partners.some(named) ? "confirmed" : null;
  }
};

// Every family with a reader. The families name disjoint answers, so their order decides nothing.
const LINK_FAMILIES: readonly LinkFamily[] = [ ADOBE_AUTHORIZE, ADOBE_CLASSIC, ADOBE_CLASSIC_SESSION, ADOBE_PROFILES, FOOD_NETWORK_PARTNERS, FOOD_NETWORK_USER ];

/**
 * The family that names an answer by its method, status, host and path.
 * @param head - The answer's head.
 * @returns The family, or null when no family names the answer.
 */
function familyOf(head: LinkAnswerHead): Nullable<LinkFamily> {

  return LINK_FAMILIES.find((family) => family.names(head)) ?? null;
}

/**
 * Reads one answer for a channel website's TV provider link, by the family that names it.
 * @param answer - The answer, with the instant it arrived.
 * @returns Confirmed or logged out when the answer's family reads it so, or null when no family names the answer or its family reads nothing from it.
 */
export function readLinkAnswer(answer: LinkAnswer): Nullable<LinkVerdict> {

  return familyOf(answer)?.read(answer) ?? null;
}

/**
 * Reads what the watch tests an answer by before its body: its request's method, its status, and its address's host and path.
 * @param response - The answer the page received.
 * @returns The answer's head, or null when its address cannot be read.
 */
function headOf(response: HTTPResponse): Nullable<LinkAnswerHead> {

  const address = URL.parse(response.url());

  if(address === null) {

    return null;
  }

  return { host: address.host, method: response.request().method(), path: address.pathname, status: response.status() };
}

/**
 * Watches a page's answers for its TV provider link, and those of each window its caller hands it through follow, until stop. Each answer a family names has
 * its body read against the time of day it arrived and its reading kept with the clock's monotonic reading read back to back with that time of day as the
 * answer's event fires, in the order of those readings, so a body that finishes reading late still takes its answer's place, and beside whether it shows the
 * site itself using its link, by what its family declares a confirmation shows. Every authorize answer has, apart from that, its refusal reading kept in the same
 * order, a refusal or nothing, so the latest authorize answer decides whether the channel was refused. An answer no family names has no body read. A body that
 * cannot be read, as one of a page that closed or navigated away before it could be read, gives no reading, and a body that finishes reading once the watch has
 * stopped is dropped.
 * @param options - The page and the clock.
 * @param options.clock - The clock each answer's arrival is read on: its time of day for the answer's own expiry, and its monotonic reading for the order the
 *   watch keeps and every instant a caller hands it.
 * @param options.page - The page to watch.
 * @returns The watch.
 */
export function watchLinkAnswers({ clock, page }: { readonly clock: Clock; readonly page: Page }): LinkWatch {

  // Every deciding reading, in the order its answer arrived, each beside whether it shows the site itself using its link; every authorize answer's refusal
  // reading, in the same order; and every page the watch listens on.
  const readings: { readonly reading: LinkReading; readonly use: boolean }[] = [];
  const authorizations: { readonly arrivedAt: number; readonly refused: boolean }[] = [];
  const pages: Page[] = [];

  let stopped = false;

  // Whether an answer arrived after an instant, every answer counting when none is given.
  const since = ({ arrivedAt }: { readonly arrivedAt: number }, after?: number): boolean => (after === undefined) || (arrivedAt > after);

  // A body read finishes in its own time, so an entry takes the place its answer's arrival gives it in its list rather than the list's end.
  const keepInArrivalOrder = <T>(list: T[], entry: T, arrivalOf: (kept: T) => number): void => {

    list.splice(list.findLastIndex((kept) => arrivalOf(kept) <= arrivalOf(entry)) + 1, 0, entry);
  };

  const onResponse = (response: HTTPResponse): void => {

    const now = clock.now();
    const nowMonotonic = clock.monotonic();
    const head = headOf(response);
    const family = (head === null) ? null : familyOf(head);

    if((head === null) || (family === null)) {

      return;
    }

    void response.text().then((body) => {

      const answer = { ...head, arrivedAt: now, body };
      const verdict = family.read(answer);

      if(stopped) {

        return;
      }

      if(family === ADOBE_AUTHORIZE) {

        keepInArrivalOrder(authorizations, { arrivedAt: nowMonotonic, refused: readPlanRefusal(answer) }, (kept) => kept.arrivedAt);
      }

      if(verdict === null) {

        return;
      }

      keepInArrivalOrder(readings, { reading: { arrivedAt: nowMonotonic, verdict }, use: (verdict === "confirmed") && (family.confirms === "use") },
        (kept) => kept.reading.arrivedAt);
    }).catch(() => { /* A body that cannot be read gives no reading. */ });
  };

  const follow = (window: Page): void => {

    if(stopped || pages.includes(window)) {

      return;
    }

    pages.push(window);
    window.on("response", onResponse);
  };

  const stop = (): void => {

    if(stopped) {

      return;
    }

    stopped = true;

    for(const watched of pages) {

      watched.off("response", onResponse);
    }
  };

  follow(page);

  return {

    [Symbol.dispose]: stop,
    follow,
    latest: (after?: number): Nullable<LinkReading> => readings.findLast(({ reading }) => since(reading, after))?.reading ?? null,
    refused: (after?: number): boolean => authorizations.findLast((authorization) => since(authorization, after))?.refused ?? false,
    stop,
    used: (after?: number): boolean => readings.some(({ reading, use }) => use && since(reading, after))
  };
}

// The watch an establishment tune runs on its page, kept by the page so the entry goes with the page and is never read for another. The watch itself is kept,
// rather than a reading copied out of it, so a read answers the latest reading as it stands at that moment.
const tuneWatches = new WeakMap<Page, LinkWatch>();

/**
 * Starts the network reading of an establishment tune's page and sets the page's entry to it, which readTuneLink and readTuneRefusal answer from. The caller
 * starts it before the tune navigates, so the answers the tune's first load brings are read, and stops it when the establishment ends, the entry keeping the
 * readings it reached.
 * @param page - The tune's page.
 * @param clock - The clock each answer's arrival is read on.
 * @returns The watch, whose stop the caller owns.
 */
export function watchTuneLink(page: Page, clock: Clock): LinkWatch {

  const watch = watchLinkAnswers({ clock, page });

  tuneWatches.set(page, watch);

  return watch;
}

/**
 * Reads the latest reading of a page's establishment tune at this moment.
 * @param page - The page.
 * @returns The latest deciding reading of the page's tune, or null when its tune ran no watch or no answer decided.
 */
export function readTuneLink(page: Page): Nullable<LinkReading> {

  return tuneWatches.get(page)?.latest() ?? null;
}

/**
 * Reads whether the latest authorize answer of a page's establishment tune, or the latest that arrived after an instant, refused the channel under the TV
 * provider's denial at this moment.
 * @param page - The page.
 * @param after - The tune clock's monotonic reading after which an answer counts, every answer of the tune counting when none is given.
 * @returns True when that answer refused the channel, and false when it did not, when none arrived, or when the page's tune ran no watch.
 */
export function readTuneRefusal(page: Page, after?: number): boolean {

  return tuneWatches.get(page)?.refused(after) ?? false;
}
