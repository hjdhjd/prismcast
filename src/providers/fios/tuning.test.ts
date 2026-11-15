/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tuning.test.ts: Unit tests for the Fios TV provider module. The provider reads the account's whole lineup from the guide's store in one evaluate and tunes by
 * clicking through the guide, so every surface it has is drivable from the general page double: each in-page function carries its own name, and the double
 * answers each call by that name.
 *
 * The describes split by behavior surface. The preparation rows read the scripts the prepare hook registers, run the preparation script against a stub window
 * and a synthetic document, and resolve the session renewal's page to the hook. The reader rows run the exported in-page reader against a synthetic root
 * carrying the real store finder, and the session expiry rows run the exported expiry reader against a stub window's local storage. The fold and resolution rows
 * read discovery's output and the guide row a tune resolves to, which the strategy names in its row wait, over a fixture lineup whose call letters and local
 * numbers are invented for these rows and name no market. The discovery rows read the guide a second time over a held lineup, once with a read that replaces it,
 * once with a read whose entitlements keep nothing, and once each with a walk whose page closes while its guide wait or its lineup read is out. The listing rows
 * read discovery's answer and the cached lineup over reads whose rights codes and in-home flag vary, and resolve the channels the listing leaves out. The
 * tune-flow rows walk the guide click from the row wait to the player, tune again over a later read that lacks a channel, and run the strategy's in-page dialog
 * close against a synthetic document.
 */
import type { ChannelSelectionProfile, DiscoveredChannel, Nullable } from "../../types/index.ts";
import { DISCOVERY_WALK_TIMEOUT, installReduxStoreFinder } from "../../browser/tuning/shared.ts";
import { EvaluateTimeoutError, LOG, registerAbortController, runWithStreamContext, unregisterAbortController } from "../../utils/index.ts";
import type { FakePage, PendingPageCall } from "../../testing.helpers.ts";
import type { FiosEntitlement, FiosLineupRead, FiosLineupRow } from "./tuning.ts";
import { afterEach, describe, test } from "node:test";
import { fiosProvider, readFiosLineup } from "./tuning.ts";
import { firstOf, makeFakePage, registeredScript, settleOnMockTimers, withDocument } from "../../testing.helpers.ts";
import { CONFIG } from "../../config/index.ts";
import assert from "node:assert/strict";
import { getProfileForUrl } from "../../config/profiles.ts";
import { getStrategyPreparer } from "../../browser/channelSelection.ts";
import { setImmediate as immediate } from "node:timers/promises";
import { makeProfile } from "../../config/profiles.helpers.ts";
import { readFiosSessionExpiry } from "./signIn.ts";

/**
 * Builds one lineup row as the reader returns it. A row is SD and names no HD row unless it says otherwise, its full guide name is its sign unless it gives one,
 * and its service id is derived from its number so a row a tune scrolls to reads back as the number it was built from.
 * @param num - The channel number.
 * @param sign - The guide sign.
 * @param tsId - The station id.
 * @param options - The row's HD flag, the HD row it names, and its full guide name.
 * @returns The row.
 */
function lineupRow(num: string, sign: string, tsId: string, options: { hd?: boolean; hdeNum?: string; name?: string } = {}): FiosLineupRow {

  return { hd: options.hd ?? false, hdeNum: options.hdeNum ?? "", name: options.name ?? sign, num, sId: "s" + num, sign, tsId };
}

/* The fixture lineup, in the guide's own order. CNN is an SD station on two rows naming its HD station's row; HLN is an SD station on two rows with no HD
 * partner; FOXNEWS names an HD station whose sign differs, and CNBC names none but shares its HD station's sign; CNN ESP is a station the account is not entitled
 * to; the two STZESH rows are HD stations sharing one sign. PLEX1 and PLEX2 are SD stations each naming the HD row of the other's bare sign; BIGN is one station
 * listing its SD row ahead of its HD row; TRAVELHD is an HD station with no partner, its marker unspaced; and the PREMHD rows are HD stations sharing one sign
 * whose full names carry the marker before a feed parenthetical. The local affiliates are signed the way the guide signs them, network then call letters: a CBS
 * affiliate with an HD row, two PBS affiliates, and a FOX affiliate beside the national FOX Weather, with CNBC WRL as a national whose second word has the shape
 * of call letters.
 */
const FIXTURE_ROWS: FiosLineupRow[] = [
  lineupRow("0031", "CBS WXXD", "90031", { hdeNum: "531" }),
  lineupRow("0033", "PBS WQQC", "90033"),
  lineupRow("0037", "PBS WZZC", "90037"),
  lineupRow("0039", "FOX WXXD", "90039"),
  lineupRow("0100", "CNN", "10142", { hdeNum: "600" }),
  lineupRow("0101", "HLN", "90101"),
  lineupRow("0102", "CNBC", "90102"),
  lineupRow("0108", "CNBC WRL", "90108"),
  lineupRow("0114", "FOX Weather", "90114"),
  lineupRow("0118", "FOXNEWS", "90118", { hdeNum: "618" }),
  lineupRow("0140", "PLEX1", "90140", { hdeNum: "641" }),
  lineupRow("0141", "PLEX2", "90141", { hdeNum: "640" }),
  lineupRow("0150", "BIGN", "90150"),
  lineupRow("0531", "CBS WXXD", "90531", { hd: true }),
  lineupRow("0600", "CNN HD", "58646", { hd: true }),
  lineupRow("0602", "CNBC", "90602", { hd: true }),
  lineupRow("0611", "CNN ESP", "90611"),
  lineupRow("0618", "FoxNewsHD", "90618", { hd: true }),
  lineupRow("0640", "PLEX1 HD", "90640", { hd: true }),
  lineupRow("0641", "PLEX2 HD", "90641", { hd: true }),
  lineupRow("0650", "BIGN HD", "90150", { hd: true }),
  lineupRow("0655", "TRAVELHD", "90655", { hd: true }),
  lineupRow("0856", "STZESH", "90856", { hd: true, name: "Starz Encore Suspense HD" }),
  lineupRow("0863", "STZESH", "90863", { hd: true, name: "STARZ Encore Espanol" }),
  lineupRow("0870", "PREMHD", "90870", { hd: true, name: "Premiere HD (East)" }),
  lineupRow("0871", "PREMHD", "90871", { hd: true, name: "Premiere HD (West)" }),
  lineupRow("1541", "CNN", "10142", { hdeNum: "600" }),
  lineupRow("1542", "HLN", "90101")
];

/**
 * Builds a read of the fixture lineup: the account entitled to the stations given, in that order, each at the rights code the row names for it or at none, in
 * the home or, unless the row says so, out of it.
 * @param ids - The entitled station ids.
 * @param options - The rights code of each station the row names one for, and whether the session is in the home.
 * @returns The read.
 */
function fixtureRead(ids: readonly string[], options: { codes?: Readonly<Record<string, number>>; inHome?: boolean } = {}): FiosLineupRead {

  const entitled: FiosEntitlement[] = ids.map((id) => ({ cr: options.codes?.[id] ?? null, id }));

  return { entitled, inHome: options.inHome ?? false, rows: FIXTURE_ROWS };
}

// The fixture read: every station entitled except CNN ESP's, none carrying a rights code, so every entitled channel is one the site plays.
const FIXTURE = fixtureRead(Array.from(new Set(FIXTURE_ROWS.map((row) => row.tsId))).filter((tsId) => tsId !== "90611"));

// A later read over the same account, entitled to HLN and to CNN ESP alone: CNN ESP joins the fixture lineup, and every other channel leaves it.
const LATE_READ = fixtureRead([ "90101", "90611" ]);

/* The dialogs a guide can show, each open with its own close button: the site's default-channel prompt, its notification prompt, and a program card whose
 * title is the program's name, offering Watch now. The preparation's watcher closes the site's prompts alone, and the strategy's close takes every dialog.
 */
const GUIDE_DIALOGS = [
  "<div class=\"modal show\"><div class=\"modal-dialog\" id=\"default-channel\"><div class=\"modal-header\">",
  "<button class=\"btn-close btn-close-white\" aria-label=\"Close\"></button></div><div class=\"modal-body\"><div class=\"ConfigureDefaultChannel\">",
  "<div class=\"ConfigureDefaultChannelTitle\">Set default channel?</div></div></div></div></div>",
  "<div class=\"modal show\"><div class=\"modal-dialog\" id=\"notification\"><div class=\"modal-body\"><div class=\"modal-title\">Browser Notification</div>",
  "</div><button class=\"btn-close\"></button></div></div>",
  "<div class=\"modal show\"><div class=\"modal-dialog\" id=\"program-card\"><button class=\"btn-close\"></button><div class=\"modal-body\">",
  "<div class=\"modal-title\">Evening News</div><button>Watch now</button></div></div></div>"
].join("");

/* The dialogs the strategy's close passes over: one kept in the document without the show class, its close button in place, and one shown with no close
 * button to click.
 */
const SKIPPED_DIALOGS = [
  "<div class=\"modal\"><div class=\"modal-dialog\" id=\"hidden\"><button class=\"btn-close\"></button><div class=\"modal-body\"></div></div></div>",
  "<div class=\"modal show\"><div class=\"modal-dialog\" id=\"closeless\"><div class=\"modal-body\"></div></div></div>"
].join("");

/**
 * Runs a body inside a synthetic document holding the guide's dialogs and the dialogs a row adds after them, every close button recording the id of the
 * dialog it closes when clicked.
 * @param body - The assertions, handed the ids of the dialogs closed so far, in click order.
 * @param added - The markup of the dialogs a row adds after the guide's own.
 */
function withGuideDialogs(body: (closed: string[]) => void, added = ""): void {

  withDocument(GUIDE_DIALOGS + added, () => {

    const closed: string[] = [];

    for(const close of Array.from(document.querySelectorAll(".btn-close"))) {

      close.addEventListener("click", () => { closed.push(close.closest(".modal-dialog")?.id ?? ""); });
    }

    body(closed);
  });
}

// The answers a guide page double gives: the program card's state after the cell click, how many dialogs the close step clicks, the lineup read when a row
// reads one other than the fixture's, whether the wait for the guide's first rows fails, and, for a row that answers them itself, the lineup read and every
// selector wait.
interface GuideAnswers {

  card?: unknown;
  closed?: number;
  lineup?: FiosLineupRead;
  onLineupRead?: (call: PendingPageCall<unknown>) => void;
  onWaitForSelector?: (call: PendingPageCall<unknown>, index: number) => void;
  rowWaitFails?: boolean;
}

/**
 * Reads the name of the page function a page double's evaluate was handed.
 * @param call - The recorded evaluate.
 * @returns The page function's name.
 */
function pageFunctionName(call: PendingPageCall<unknown>): string {

  return (call.args[0] as { name?: string }).name ?? "";
}

/**
 * Builds a page double that answers the strategy's every page function by name, with the fixture lineup, the dialog count the row asks for and a clear guide
 * after it, a rendered row and cell, the card state the row asks for, and a mounted player.
 * @param answers - What the row varies.
 * @returns The double.
 */
function makeGuidePage(answers: GuideAnswers = {}): FakePage {

  return makeFakePage({

    documentReadyState: "complete",
    onEvaluate: (call) => {

      switch(pageFunctionName(call)) {

        case "readFiosLineup":

          if(answers.onLineupRead) {

            answers.onLineupRead(call);
          } else {

            call.resolve(answers.lineup ?? FIXTURE);
          }

          break;

        case "closeFiosDialogs":

          call.resolve(answers.closed ?? 0);

          break;

        case "isFiosDialogOpen":

          call.resolve(false);

          break;

        case "scrollFiosRowIntoView":

          call.resolve(undefined);

          break;

        case "clickFiosProgramCell":
        case "isFiosPlayerMounted":

          call.resolve(true);

          break;

        case "advanceFiosProgramCard":

          call.resolve(answers.card ?? { kind: "watch" });

          break;

        default:

          call.reject(new Error("The strategy evaluated a page function these rows do not answer."));

          break;
      }
    },
    onWaitForSelector: answers.onWaitForSelector ?? ((call): void => {

      if(answers.rowWaitFails) {

        call.reject(new Error("Waiting for the guide's rows timed out."));

        return;
      }

      call.resolve({});
    })
  });
}

/**
 * Waits, one turn of the event loop at a time, until the page double has received the selector wait at an index, so a row can hold that wait open and answer it
 * late.
 * @param fake - The page double.
 * @param index - The wait's position among the selector waits, the guide's first rows at zero.
 * @returns The wait, still pending.
 */
async function selectorWaitAt(fake: FakePage, index: number): Promise<PendingPageCall<unknown>> {

  for(let turn = 0; turn < 50; turn++) {

    const wait = fake.selectorWaits[index];

    if(wait) {

      return wait;
    }

    // Sequential by definition: each turn lets the strategy run up to its next wait before the double is read again.
    // eslint-disable-next-line no-await-in-loop
    await immediate();
  }

  throw new Error("The strategy never reached selector wait " + String(index) + ".");
}

// Narrows a neutral profile to what the strategy requires: the Fios selection strategy and a non-null channel selector.
function fiosProfile(channelSelector: string): ChannelSelectionProfile {

  return makeProfile({ channelSelection: { strategy: "fiosGuide" }, channelSelector }) as ChannelSelectionProfile;
}

/**
 * Resolves a selector through the strategy itself, stopping the tune at its row wait, and reads back the guide row it waited for.
 * @param channelSelector - The selector to resolve.
 * @param lineup - The read the tune makes, the fixture's unless the row gives one.
 * @returns The awaited row's number, or null when the selector resolved to nothing.
 */
async function resolvedRow(channelSelector: string, lineup: FiosLineupRead = FIXTURE): Promise<Nullable<string>> {

  const fake = makeGuidePage({ lineup, onWaitForSelector: (call, index): void => {

    if(index === 0) {

      call.resolve({});

      return;
    }

    call.reject(new Error("These rows stop the tune at its row wait."));
  } });

  await fiosProvider.strategy.execute(fake.page, fiosProfile(channelSelector));

  const rowWait = fake.selectorWaits[1];

  return rowWait ? (/data-attr="s(\d+)"/.exec(String(rowWait.args[0]))?.[1] ?? null) : null;
}

/**
 * Discovers the fixture lineup through the provider.
 * @returns The discovered channels.
 */
async function discoverFixture(): Promise<DiscoveredChannel[]> {

  return (await fiosProvider.discoverChannels(makeGuidePage().page)).channels;
}

/**
 * Finds a discovered channel by its selector.
 * @param channels - The discovery output.
 * @param channelSelector - The selector.
 * @returns The channel, or undefined.
 */
function channelBySelector(channels: DiscoveredChannel[], channelSelector: string): DiscoveredChannel | undefined {

  return channels.find((channel) => channel.channelSelector === channelSelector);
}

/**
 * Runs a body with a stub installed as the window global, restored on the way out whether the body returns or throws. The page functions under test read their
 * storage and location through the window global, so a stub installed here is the only page state they see.
 * @param stub - The stub window.
 * @param body - The body to run.
 */
function withStubWindow(stub: unknown, body: () => void): void {

  const slots = globalThis as { window?: unknown };
  const hadWindow = "window" in slots;
  const priorWindow = slots.window;

  slots.window = stub;

  try {

    body();
  } finally {

    if(hadWindow) {

      slots.window = priorWindow;
    } else {

      delete slots.window;
    }
  }
}

afterEach(() => {

  // The channel cache is module state, so every row starts from the cleared state a browser restart produces.
  fiosProvider.strategy.clearCache?.();
});

describe("Fios TV page preparation", () => {

  // One observation the stub MutationObserver recorded: the callback it was built with, and the node and options it was asked to observe.
  interface Observation {

    callback: () => void;
    options: unknown;
    target: unknown;
  }

  // A stub window and what the preparation script did to it: every observation its MutationObserver recorded, and every write its session storage took.
  interface StubWindow {

    observations: Observation[];
    window: Record<string, unknown>;
    writes: string[][];
  }

  // A page double answering every new-document registration, which is all the prepare hook needs from it.
  function makePreparedPage(): FakePage {

    return makeFakePage({ onEvaluateOnNewDocument: (registration) => { registration.resolve({ identifier: "script" }); } });
  }

  /**
   * Prepares a page double and hands back the preparation script it registered, bound to the host it was registered with, so a row runs it the way the page does.
   * @returns The bound preparation script.
   */
  async function registeredPreparation(): Promise<() => void> {

    const fake = makePreparedPage();

    await fiosProvider.strategy.prepare?.(fake.page);

    const [ script, host ] = fake.newDocumentScripts[1]?.args ?? [];

    return (): void => { (script as (siteHost: unknown) => void)(host); };
  }

  /**
   * Builds the stub window the preparation script runs against: a location on the host given, a session storage recording its writes, a service worker
   * registration whose prototype carries no showNotification, and a MutationObserver recording each observation. A row adds or replaces members through the
   * extras, and carries no Notification, PushManager or PushSubscription unless it adds one.
   * @param hostname - The document's host.
   * @param extras - Members the row adds or replaces.
   * @returns The stub and its records.
   */
  function makeStubWindow(hostname: string, extras: Record<string, unknown> = {}): StubWindow {

    const observations: Observation[] = [];
    const writes: string[][] = [];

    return {

      observations,
      window: {

        MutationObserver: class {

          readonly callback: () => void;

          constructor(callback: () => void) {

            this.callback = callback;
          }

          observe(target: unknown, options: unknown): void {

            observations.push({ callback: this.callback, options, target });
          }
        },
        ServiceWorkerRegistration: { prototype: {} },
        location: { hostname },
        sessionStorage: { setItem: (key: string, value: string): void => { writes.push([ key, value ]); } },
        ...extras
      },
      writes
    };
  }

  test("registers the store finder and then the preparation script, each once per page across two calls", async () => {

    const fake = makePreparedPage();

    await fiosProvider.strategy.prepare?.(fake.page);
    await fiosProvider.strategy.prepare?.(fake.page);

    assert.equal(fake.newDocumentScripts.length, 2, "two scripts in all, so the second call registers nothing");
    assert.equal(fake.newDocumentScripts[0]?.args.length, 1, "the finder first, registered with no argument");
    assert.equal(fake.newDocumentScripts[1]?.args[1], "tv.verizon.com", "then the preparation, handed the site's host");
  });

  test("rejects a preparation held past its bound, and a later call registers nothing", async (t) => {

    // The finder answers and the preparation does not. Its bound is the evaluate wrapper's default, which arms on the system clock, so the row drives it through the
    // timer mock.
    t.mock.timers.enable({ apis: ["setTimeout"] });

    const fake = makeFakePage({ onEvaluateOnNewDocument: (registration, index) => {

      if(index === 0) {

        registration.resolve({ identifier: "finder" });
      }
    } });
    const preparing = fiosProvider.strategy.prepare?.(fake.page);

    for(let turn = 0; (turn < 20) && (fake.newDocumentScripts.length < 2); turn++) {

      // eslint-disable-next-line no-await-in-loop -- Each turn has to settle before the registrations are read again.
      await Promise.resolve();
    }

    assert.equal(fake.newDocumentScripts.length, 2, "precondition: the preparation stands open behind the finder");

    let answered = false;

    const mark = (): void => { answered = true; };

    void preparing?.then(mark, mark);

    t.mock.timers.tick(14999);
    await immediate();

    assert.equal(answered, false, "the install is still out a millisecond short of its bound");

    t.mock.timers.tick(1);

    await assert.rejects(async () => preparing, EvaluateTimeoutError);
    await fiosProvider.strategy.prepare?.(fake.page);

    assert.equal(fake.newDocumentScripts.length, 2, "the second call registers nothing, the install's key standing after the lapse");
  });

  test("sets the opt-out flag on the site's host and does nothing on any other", async () => {

    const prepare = await registeredPreparation();
    const site = makeStubWindow("tv.verizon.com");
    const signIn = makeStubWindow("secure.verizon.com");
    const refused = makeStubWindow("tv.verizon.com", { sessionStorage: { setItem: (): void => { throw new Error("Storage is refused."); } } });

    withDocument("", () => {

      withStubWindow(site.window, prepare);
      withStubWindow(signIn.window, prepare);
      withStubWindow(refused.window, () => {

        assert.doesNotThrow(prepare, "a document whose storage is refused is left alone");
      });
    });

    assert.deepEqual(site.writes, [[ "devtoolstatus", "true" ]], "the site's own document gets the flag");
    assert.deepEqual(signIn.writes, [], "the sign-in host's document gets nothing");
    assert.equal("Notification" in signIn.window, false, "no API is defined there");
    assert.equal(signIn.observations.length, 0, "and no watcher installed");
    assert.equal(refused.observations.length, 1, "while a refused storage leaves the rest of the preparation standing");
  });

  test("defines the notification and push API the site checks for when the browser lacks it, and leaves every member the browser carries alone", async () => {

    const prepare = await registeredPreparation();
    const bare = makeStubWindow("tv.verizon.com");
    const ownNotification = { permission: "denied" };
    const ownPushManager = {};
    const ownPushSubscription = {};
    const ownShowNotification = async (): Promise<void> => Promise.resolve();
    const carrying = makeStubWindow("tv.verizon.com", { Notification: ownNotification, PushManager: ownPushManager, PushSubscription: ownPushSubscription,
      ServiceWorkerRegistration: { prototype: { showNotification: ownShowNotification } } });

    withDocument("", () => {

      withStubWindow(bare.window, prepare);
      withStubWindow(carrying.window, prepare);
    });

    const notification = bare.window["Notification"] as { new(): object; permission: string; requestPermission: (callback?: unknown) => Promise<string> };
    const answers: string[] = [];
    const { showNotification } = (bare.window["ServiceWorkerRegistration"] as { prototype: { showNotification?: () => Promise<void> } }).prototype;

    assert.equal(notification.permission, "granted", "the permission reads granted");
    assert.equal(await notification.requestPermission((permission: string): void => { answers.push(permission); }), "granted", "a request resolves granted");
    assert.deepEqual(answers, ["granted"], "and answers its callback the same");
    assert.deepEqual({ ...new notification() }, { onclick: null, onclose: null, onerror: null, onshow: null }, "a notification it builds carries no handlers");
    assert.equal(typeof bare.window["PushManager"], "function", "a push manager exists");
    assert.equal((bare.window["PushSubscription"] as { prototype: { getKey: () => unknown } }).prototype.getKey(), null, "a subscription answers no key");
    assert.ok(showNotification, "a registration carries showNotification");
    await assert.doesNotReject(showNotification(), "which resolves");
    assert.equal(carrying.window["Notification"], ownNotification, "a Notification the browser carries is left in place");
    assert.equal(ownNotification.permission, "denied", "with its own permission");
    assert.equal(carrying.window["PushManager"], ownPushManager, "and so is a push manager it carries");
    assert.equal(carrying.window["PushSubscription"], ownPushSubscription, "and a push subscription");
    assert.equal((carrying.window["ServiceWorkerRegistration"] as { prototype: { showNotification?: unknown } }).prototype.showNotification, ownShowNotification,
      "and a registration prototype's own showNotification");
  });

  test("watches the Document node for the site's own prompts and closes them, leaving every other dialog open", async () => {

    const prepare = await registeredPreparation();
    const site = makeStubWindow("tv.verizon.com");

    withGuideDialogs((closed) => {

      withStubWindow(site.window, prepare);

      const observation = firstOf(site.observations, "watcher observation");

      assert.equal(site.observations.length, 1, "one watcher for the document");

      // The identity is read as a boolean, because a failing comparison of DOM nodes would render each node whole into its message.
      assert.equal(observation.target === document, true, "observing the Document node itself");
      assert.deepEqual(observation.options, { attributeFilter: ["class"], attributes: true, childList: true, subtree: true },
        "and its whole subtree, insertions and class changes alike");
      assert.deepEqual(closed, [], "nothing closes before the document changes");

      observation.callback();

      assert.deepEqual(closed, [ "default-channel", "notification" ], "a batch of changes closes the default-channel prompt and the notification prompt only");
    });
  });

  test("the session renewal's page resolves to a profile whose preparer is the Fios strategy's own", () => {

    // The renewal page loads through the shared page helper, which prepares a page by the profile its URL resolves to, so a renewal URL on a host outside the
    // Fios profile would load unprepared and end the session as a private one. Absent preparers would compare equal, so the row reads a function first.
    const preparer = getStrategyPreparer(getProfileForUrl(fiosProvider.signIn.renewal?.url).profile);

    assert.equal(typeof preparer, "function", "the renewal URL resolves to a profile that prepares its pages");
    assert.equal(preparer, fiosProvider.strategy.prepare, "and that preparer is the Fios strategy's own");
  });
});

describe("readFiosLineup - the in-page lineup reader", () => {

  /**
   * Installs the real store finder on a page double, then runs a body inside a synthetic document whose root carries a store with the state given, the finder
   * already published on that document's window.
   * @param state - The store's state, or null for a root with no React key at all.
   * @param body - The assertions.
   */
  async function withStoreState(state: Nullable<Record<string, unknown>>, body: () => void): Promise<void> {

    const publishFinder = await registeredScript(installReduxStoreFinder);

    withDocument("<div id=\"root\"></div>", () => {

      publishFinder();

      if(state) {

        const store = { dispatch: (): void => { /* Never dispatched here. */ }, getState: (): Record<string, unknown> => state };

        (document.getElementById("root") as unknown as Record<string, unknown>)["__reactContainer$fixture"] = { current: { child: { memoizedProps: { store } } } };
      }

      body();
    });
  }

  test("returns the catalog's rows, signs and names collapsed, with the entitled station ids", async () => {

    const catalog = [
      { cNa: "CNN HD", cSign: "CNN HD", num: "0600", refChannels: {}, sId: "s0600", tags: { HD: "True" }, tsId: "58646" },
      { cNa: "  FOX   Weather ", cSign: "FOX  Weather", num: "0114", refChannels: { hdeNum: "" }, sId: "s0114", tags: { HD: "False" }, tsId: "90114" },
      { cNa: "CNN", cSign: "CNN ", num: "0100", refChannels: { hdeNum: "600" }, sId: "s0100", tags: { HD: "False" }, tsId: "10142" }
    ];

    await withStoreState({ guide: { catalog, subscribedChannels: { entitlement: [ { id: "58646" }, { id: "10142" } ] } } }, () => {

      assert.deepEqual(readFiosLineup(), {

        entitled: [ { cr: null, id: "58646" }, { cr: null, id: "10142" } ],
        inHome: false,
        rows: [
          { hd: true, hdeNum: "", name: "CNN HD", num: "0600", sId: "s0600", sign: "CNN HD", tsId: "58646" },
          { hd: false, hdeNum: "", name: "FOX Weather", num: "0114", sId: "s0114", sign: "FOX Weather", tsId: "90114" },
          { hd: false, hdeNum: "600", name: "CNN", num: "0100", sId: "s0100", sign: "CNN", tsId: "10142" }
        ]
      }, "every row in the store's order, the HD tag read as a flag and the HD-row number carried through");
    });
  });

  test("returns null until the store holds a non-empty catalog and the entitlement list", async () => {

    const row = { cNa: "CNN", cSign: "CNN", num: "0100", sId: "s0100", tags: { HD: "False" }, tsId: "10142" };

    await withStoreState(null, () => {

      assert.equal(readFiosLineup(), null, "a root with no React mount reads null");
    });

    await withStoreState({ guide: { catalog: [], subscribedChannels: { entitlement: [] } } }, () => {

      assert.equal(readFiosLineup(), null, "an empty catalog reads null");
    });

    await withStoreState({ guide: { catalog: [row], subscribedChannels: {} } }, () => {

      assert.equal(readFiosLineup(), null, "a catalog without the entitlement list reads null");
    });
  });

  /**
   * Reads the lineup from a store holding the state given.
   * @param state - The store's state.
   * @returns The read.
   */
  async function readStore(state: Record<string, unknown>): Promise<Nullable<FiosLineupRead>> {

    let read: Nullable<FiosLineupRead> = null;

    await withStoreState(state, () => {

      read = readFiosLineup();
    });

    return read;
  }

  test("reads each station's rights code from its first entitlement entry, a code that is not a number as none, and the in-home flag as the site does",
    async () => {

      const catalog = [{ cNa: "CNN HD", cSign: "CNN HD", num: "0600", refChannels: {}, sId: "s0600", tags: { HD: "True" }, tsId: "58646" }];
      const guide = { catalog, subscribedChannels: { entitlement: [ { cr: 3, id: "58646" }, { cr: 7, id: "58646" }, { cr: "7", id: "10142" }, { id: "90114" } ] } };
      const inHomeOf = async (startup?: unknown): Promise<boolean | undefined> => (await readStore({ guide, ...((startup === undefined) ? {} : { startup }) }))?.inHome;

      assert.deepEqual((await readStore({ guide }))?.entitled, [ { cr: 3, id: "58646" }, { cr: null, id: "10142" }, { cr: null, id: "90114" } ],
        "one entitlement per station, the first entry's code kept, and a code that is not a number or is missing read as none");
      assert.equal(await inHomeOf({ bootup: { inHome: true } }), true, "a session the bootup marks in the home reads in the home");
      assert.equal(await inHomeOf({ bootup: { inHome: 1 } }), true, "and so does any flag the site reads as true");
      assert.equal(await inHomeOf({ bootup: { inHome: false } }), false, "a session the bootup marks out of the home reads out of it");
      assert.equal(await inHomeOf({ bootup: {} }), false, "and so does a bootup with no flag");
      assert.equal(await inHomeOf(), false, "and a store with no bootup at all");
    });

  test("a store with no in-home flag lists a channel at rights code 7, leaving out one at 3, in discovery's answer and the cached lineup", async () => {

    // The read runs against the store, and discovery folds what it read, so the missing flag is taken as the site takes it all the way to the listing.
    const catalog = [
      { cNa: "HLN", cSign: "HLN", num: "0101", refChannels: { hdeNum: "" }, sId: "s0101", tags: { HD: "False" }, tsId: "90101" },
      { cNa: "TRAVELHD", cSign: "TRAVELHD", num: "0655", refChannels: {}, sId: "s0655", tags: { HD: "True" }, tsId: "90655" }
    ];
    const read = await readStore({ guide: { catalog, subscribedChannels: { entitlement: [ { cr: 7, id: "90101" }, { cr: 3, id: "90655" } ] } } });

    assert.ok(read, "precondition: the store held a lineup");

    const { channels: listed } = await fiosProvider.discoverChannels(makeGuidePage({ lineup: read }).page);

    assert.deepEqual(listed.map((channel) => channel.channelSelector), ["HLN"], "discovery answers the channel the site plays out of the home alone");
    assert.deepEqual(fiosProvider.getCachedChannels()?.map((channel) => channel.channelSelector), ["HLN"], "and so does the cached lineup");
  });
});

/* The session expiry reader runs against a stub window whose local storage is a plain record, so every row states the exact text the site stored. Each expected
 * instant is built from its numeric components in the host's own zone, the zone the reader builds in too, so no row leans on the engine's parse of a date string,
 * and the midnight and noon hours of the twelve-hour form each have a row of their own.
 */
describe("readFiosSessionExpiry - the in-page session expiry reader", () => {

  /**
   * Builds a stub window whose local storage holds the entries given and records every key it is asked for.
   * @param entries - The stored entries, by key.
   * @returns The stub window and the keys it was asked for, in order.
   */
  function makeStorageWindow(entries: Record<string, string>): { reads: string[]; window: unknown } {

    const reads: string[] = [];
    const localStorage = {

      getItem: (key: string): Nullable<string> => {

        reads.push(key);

        return entries[key] ?? null;
      }
    };

    return { reads, window: { localStorage } };
  }

  /**
   * Runs the reader against a stub window whose local storage holds the site's tokens as the text given.
   * @param stored - The text stored under the site's tokens key.
   * @returns What the reader answered.
   */
  function readStored(stored: string): Nullable<number> {

    let answer: Nullable<number> = null;

    withStubWindow(makeStorageWindow({ "ls.tokens": stored }).window, () => {

      answer = readFiosSessionExpiry();
    });

    return answer;
  }

  /**
   * Runs the reader against a stub window whose local storage holds the tokens given, serialized the way the site writes them.
   * @param tokens - The tokens record.
   * @returns What the reader answered.
   */
  function readTokens(tokens: Record<string, unknown>): Nullable<number> {

    return readStored(JSON.stringify(tokens));
  }

  test("reads the stub window's own local storage, asking it for the site's tokens", () => {

    // The positive control for every row below: the reader asks the stub for the site's key and answers from what the stub holds, so a null in a later row is the
    // reader's verdict rather than a read that never reached the stub.
    const stub = makeStorageWindow({ "ls.tokens": JSON.stringify({ accessToken: "token", tokenExpiry: "10/22/2026 3:04:05 pm" }) });
    let answer: Nullable<number> = null;

    withStubWindow(stub.window, () => {

      answer = readFiosSessionExpiry();
    });

    assert.deepEqual(stub.reads, ["ls.tokens"], "the reader asked the stub's local storage for the site's tokens, once");
    assert.equal(answer, new Date(2026, 9, 22, 15, 4, 5).getTime(), "and answered from the expiry the stub holds");
  });

  test("reads a well-formed morning expiry as that instant in the page's zone", () => {

    assert.equal(readTokens({ accessToken: "token", tokenExpiry: "10/22/2026 9:41:07 am" }), new Date(2026, 9, 22, 9, 41, 7).getTime(),
      "a morning expiry reads as its own hour");
  });

  test("reads 12 am as the first hour of its day", () => {

    assert.equal(readTokens({ accessToken: "token", tokenExpiry: "10/23/2026 12:05:33 am" }), new Date(2026, 9, 23, 0, 5, 33).getTime(),
      "12 am is hour zero of the date it names");
  });

  test("reads 12 pm as noon", () => {

    assert.equal(readTokens({ accessToken: "token", tokenExpiry: "10/22/2026 12:30:00 pm" }), new Date(2026, 9, 22, 12, 30, 0).getTime(), "12 pm is hour twelve");
  });

  test("reads an uppercase meridiem the way it reads a lowercase one", () => {

    assert.equal(readTokens({ accessToken: "token", tokenExpiry: "10/22/2026 3:04:05 PM" }), new Date(2026, 9, 22, 15, 4, 5).getTime(),
      "an uppercase PM reads as the afternoon");
  });

  test("reads no session when the site's tokens are missing", () => {

    let answer: Nullable<number> = 0;

    withStubWindow(makeStorageWindow({}).window, () => {

      answer = readFiosSessionExpiry();
    });

    assert.equal(answer, null, "no stored tokens is the site's own signed-out reading");
  });

  test("reads no session when the site's tokens do not parse", () => {

    assert.equal(readStored("{\"accessToken\": "), null, "tokens that do not parse read as no session");
  });

  test("reads no session when the site's tokens carry no access token", () => {

    assert.equal(readTokens({ tokenExpiry: "10/22/2026 3:04:05 pm" }), null, "tokens with no access token read as no session");
    assert.equal(readTokens({ accessToken: "", tokenExpiry: "10/22/2026 3:04:05 pm" }), null, "and so do tokens whose access token is empty");
  });

  test("throws when an access token is held but its expiry is not in the form the site writes", () => {

    // A held session with an expiry this reader cannot read is a fault for the renewal to retry, never a sign-out, so it throws rather than answering null.
    assert.throws(() => readTokens({ accessToken: "token", tokenExpiry: "2026-10-22T15:04:05Z" }), /not in the form the site writes/,
      "an expiry in another form throws");
    assert.throws(() => readTokens({ accessToken: "token" }), /not in the form the site writes/, "and so does an access token with no expiry beside it");
  });
});

describe("Fios TV lineup fold", () => {

  test("keeps entitled stations only, one channel per station, preferring the HD station and naming no channel with the HD marker", async () => {

    const channels = await discoverFixture();
    const cnn = channelBySelector(channels, "CNN");

    assert.equal(channelBySelector(channels, "CNN ESP"), undefined, "a station the account is not entitled to is dropped");
    assert.deepEqual(cnn, { channelSelector: "CNN", name: "CNN", stationId: "58646" }, "the CNN rows fold to one channel carrying the HD station's id");
    assert.equal(channels.filter((channel) => channel.channelSelector === "HLN").length, 1, "two rows of one station with no HD partner are one channel");
    assert.deepEqual(channels.filter((channel) => channel.name.endsWith(" HD")), [], "no channel's name ends with the HD marker");
    assert.equal(new Set(channels.map((channel) => channel.stationId)).size, channels.length, "no two channels carry one station");
    assert.equal(new Set(channels.map((channel) => channel.channelSelector.toLowerCase())).size, channels.length, "and no two share a selector");
  });

  test("names a group by its SD partner's sign, whether or not the HD station's sign differs", async () => {

    const channels = await discoverFixture();

    assert.deepEqual(channelBySelector(channels, "FOXNEWS"), { channelSelector: "FOXNEWS", name: "FOXNEWS", stationId: "90618" },
      "FOXNEWS beside FoxNewsHD is one channel named for the SD sign, carrying the HD station's id");
    assert.deepEqual(channelBySelector(channels, "CNBC"), { channelSelector: "CNBC", name: "CNBC", stationId: "90602" }, "and so is a pair sharing one sign");
    assert.equal(channelBySelector(channels, "FoxNewsHD"), undefined, "the HD sign emits no channel of its own");
  });

  test("joins an SD station to the HD row it names before any HD station sharing its bare sign", async () => {

    const channels = await discoverFixture();

    assert.equal(channelBySelector(channels, "PLEX1")?.stationId, "90641", "PLEX1 joins the HD station its row names, not the one its bare sign matches");
    assert.equal(channelBySelector(channels, "PLEX2")?.stationId, "90640", "and PLEX2 the other way round");
  });

  test("names an HD station with no partner by its sign with an unspaced marker removed", async () => {

    const channels = await discoverFixture();

    assert.deepEqual(channelBySelector(channels, "TRAVEL"), { channelSelector: "TRAVEL", name: "TRAVEL", stationId: "90655" }, "TRAVELHD reads TRAVEL");
    assert.equal(channelBySelector(channels, "TRAVELHD"), undefined, "and the marked sign emits no channel of its own");
  });

  test("gives two groups ending with the same name their full guide names, marker removed", async () => {

    const channels = await discoverFixture();

    assert.deepEqual(channelBySelector(channels, "Starz Encore Suspense"), { channelSelector: "Starz Encore Suspense", name: "Starz Encore Suspense",
      stationId: "90856" }, "the first STZESH station takes its full name without the HD marker");
    assert.deepEqual(channelBySelector(channels, "STARZ Encore Espanol"), { channelSelector: "STARZ Encore Espanol", name: "STARZ Encore Espanol",
      stationId: "90863" }, "and so does the second");
    assert.equal(channelBySelector(channels, "STZESH"), undefined, "the shared sign emits no channel");
  });

  test("takes a colliding name's feed parenthetical from the full guide name, the marker before it removed", async () => {

    const channels = await discoverFixture();

    assert.equal(channelBySelector(channels, "Premiere (East)")?.stationId, "90870", "the first PREMHD station reads Premiere (East)");
    assert.equal(channelBySelector(channels, "Premiere (West)")?.stationId, "90871", "and the second Premiere (West)");
  });

  test("marks a network and call letters sign as an affiliate named by its network, and no other two-word sign", async () => {

    const channels = await discoverFixture();

    assert.deepEqual(channelBySelector(channels, "CBS WXXD"), { affiliate: "CBS", channelSelector: "CBS WXXD", name: "CBS", stationId: "90531" },
      "the CBS affiliate carries its network and the HD station's id, its sign kept as the selector");
    assert.deepEqual(channels.filter((channel) => channel.affiliate === "PBS").map((channel) => channel.channelSelector), [ "PBS WQQC", "PBS WZZC" ],
      "both PBS affiliates are affiliates");
    assert.equal(channelBySelector(channels, "FOX Weather")?.affiliate, undefined, "a network's two-word national is no affiliate");
    assert.equal(channelBySelector(channels, "CNBC WRL")?.affiliate, undefined, "nor is a non-network sign whose second word looks like call letters");
  });
});

describe("Fios TV channel discovery", () => {

  test("reads the guide on every call with a complete lineup cached, and the new read replaces it", async () => {

    // The second read keeps only HLN's station entitled, so an answer naming any other channel could only have come from the cache rather than from a read.
    await discoverFixture();

    assert.ok(fiosProvider.getCachedChannels(), "precondition: the first read left a complete lineup cached");

    const { channels: second } = await fiosProvider.discoverChannels(makeGuidePage({ lineup: fixtureRead(["90101"]) }).page);

    assert.deepEqual(second.map((channel) => channel.channelSelector), ["HLN"], "the second call answered what its own read found");
    assert.deepEqual(fiosProvider.getCachedChannels()?.map((channel) => channel.channelSelector), ["HLN"], "and that read replaced the cached lineup");
  });

  test("a read whose entitled fold yields no channel answers an empty list and keeps the held lineup", async () => {

    /* A catalog read alongside an empty entitlement list is a read, not a missing one, so it reaches the fold, and the fold keeps no row. Writing that fold would
     * wipe the lineup every tune resolves from, and answering the held lineup in its place would report the read as a success, so discovery answers the empty
     * list its read produced and the cache stands.
     */
    const held = await discoverFixture();
    const { channels: second } = await fiosProvider.discoverChannels(makeGuidePage({ lineup: fixtureRead([]) }).page);

    assert.deepEqual(second, [], "the empty fold answers an empty list");
    assert.deepEqual(fiosProvider.getCachedChannels(), held, "and the lineup the first read cached stands, entry for entry");
  });

  test("a walk its caller stops keeps the held lineup, even with the read it completed", async () => {

    // The page closes while the lineup read is out, so the walk finishes that read and fills its draft before it returns: the only rule standing between the
    // draft and the live cache is the closed page.
    const held = await discoverFixture();
    const read = Promise.withResolvers<PendingPageCall<unknown>>();
    const fake = makeGuidePage({ onLineupRead: read.resolve });
    const walk = fiosProvider.discoverChannels(fake.page);
    const heldRead = await read.promise;

    fake.setClosed(true);
    heldRead.resolve(LATE_READ);

    assert.deepEqual((await walk).channels.map((channel) => channel.channelSelector), [ "CNN ESP", "HLN" ], "the stopped walk still answers the read it completed");
    assert.deepEqual(fiosProvider.getCachedChannels(), held, "and the lineup the first read cached stands, entry for entry");
  });

  test("a walk whose deadline closes its page keeps the held lineup, even when its read lands after the close", async () => {

    // The page closes while the guide wait is out, so the lineup read runs on a closed page and lands in the draft after the close.
    const held = await discoverFixture();
    const wait = Promise.withResolvers<PendingPageCall<unknown>>();
    const fake = makeGuidePage({ lineup: LATE_READ, onWaitForSelector: wait.resolve });
    const walk = fiosProvider.discoverChannels(fake.page);
    const heldWait = await wait.promise;

    fake.setClosed(true);
    heldWait.resolve({});

    assert.deepEqual((await walk).channels.map((channel) => channel.channelSelector), [ "CNN ESP", "HLN" ], "the walk answers the read it made after the close");
    assert.deepEqual(fiosProvider.getCachedChannels(), held, "and the lineup the first read cached stands, entry for entry");
  });
});

/* The listing carries only the channels the site plays in the session, by the rights code of each channel row's station and the session's in-home flag, at each
 * of its points: discovery's answer, and the cached lineup the walk commits. HLN, TRAVEL, FOX Weather and CNBC WRL are single-station channels of the fixture
 * lineup, each given its own code by the rows below.
 */
describe("Fios TV playable listing", () => {

  // The rights code each single-station channel carries in the rows that read the codes.
  const CODES = { "90101": 7, "90108": 11, "90114": 1, "90655": 3 };

  /**
   * Discovers a read through the provider and reads the listing at each of its points, as its channels' selectors.
   * @param read - The lineup read.
   * @returns Discovery's answer and the cached lineup the walk committed.
   */
  async function listingOf(read: FiosLineupRead): Promise<{ cached: Nullable<string[]>; discovered: string[] }> {

    const { channels: discovered } = await fiosProvider.discoverChannels(makeGuidePage({ lineup: read }).page);

    return { cached: fiosProvider.getCachedChannels()?.map((channel) => channel.channelSelector) ?? null,
      discovered: discovered.map((channel) => channel.channelSelector) };
  }

  test("out of the home lists the channels at rights code 7, leaving out those at 3 and at every other code", async () => {

    assert.deepEqual(await listingOf(fixtureRead(Object.keys(CODES), { codes: CODES })), { cached: ["HLN"], discovered: ["HLN"] },
      "HLN, at 7, is listed, and TRAVEL at 3, FOX Weather at 1 and CNBC WRL at 11 are not, in discovery's answer and the cached lineup");
  });

  test("in the home lists the channels at rights codes 3 and 7, leaving out those at every other code", async () => {

    assert.deepEqual(await listingOf(fixtureRead(Object.keys(CODES), { codes: CODES, inHome: true })), { cached: [ "HLN", "TRAVEL" ],
      discovered: [ "HLN", "TRAVEL" ] }, "HLN at 7 and TRAVEL at 3 are listed, and FOX Weather at 1 and CNBC WRL at 11 are not, in the answer and the lineup");
  });

  test("lists a channel whose entitlement carries no rights code wherever the session is", async () => {

    assert.deepEqual(await listingOf(fixtureRead([ "90101", "90114" ], { codes: { "90114": 7 } })), { cached: [ "FOX Weather", "HLN" ],
      discovered: [ "FOX Weather", "HLN" ] }, "HLN with no code is listed out of the home beside FOX Weather at 7, in the answer and the lineup");
  });

  test("decides a folded channel by its channel row's station: with an HD row at 3 and an SD partner at 7, the channel is left out of the home, and the " +
    "reverse is listed", async () => {

    // The CNN group's channel row is its HD station's, and the FOXNEWS group's is its HD station's too, so each group's SD partner decides nothing.
    const read = fixtureRead([ "10142", "58646", "90118", "90618" ], { codes: { "10142": 7, "58646": 3, "90118": 3, "90618": 7 } });

    assert.deepEqual(await listingOf(read), { cached: ["FOXNEWS"], discovered: ["FOXNEWS"] },
      "CNN, its HD row at 3, is left out, and FOXNEWS, its HD row at 7, is listed, in the answer and the lineup");
    assert.equal(await resolvedRow("CNN", read), "0600", "while a tune of CNN still resolves to the HD row it clicks");
  });

  test("resolves a selector typed with a straight apostrophe to a full guide name written with a curly one", async () => {

    // Stations sharing one sign each take their full guide name as their selector, which is filed normalized.
    const rows = [ lineupRow("0700", "KIMS", "90700", { hd: true, name: "Kim\u2019s East HD" }),
      lineupRow("0701", "KIMS", "90701", { hd: true, name: "Kim\u2019s West HD" }) ];

    assert.equal(await resolvedRow("Kim's West", { entitled: [ { cr: null, id: "90700" }, { cr: null, id: "90701" } ], inHome: false, rows }), "0701",
      "the row whose curly full name the selector names");
  });

  test("resolves every channel the listing leaves out, so its tune reaches the site's own refusal, and a tune's read lists the channels the site plays", async (t) => {

    t.mock.method(LOG, "warn", () => { /* The not-found diagnostic is not under test here. */ });

    const read = fixtureRead([ "10142", "58646", ...Object.keys(CODES) ], { codes: { ...CODES, "10142": 7, "58646": 3 } });

    assert.equal(await resolvedRow("CNN", read), "0600", "CNN, left out, resolves to its HD row");
    assert.equal(await resolvedRow("TRAVEL", read), "0655", "and so does TRAVEL, at 3");
    assert.equal(await resolvedRow("FOX Weather", read), "0114", "and FOX Weather, at 1");
    assert.equal(await resolvedRow("CNBC WRL", read), "0108", "and CNBC WRL, at 11");

    const refused = await fiosProvider.strategy.execute(makeGuidePage({ card: { kind: "refused", line: "In home only" }, lineup: read }).page, fiosProfile("CNN"));

    assert.deepEqual(refused, { reason: "Fios TV refused CNN: In home only.", success: false }, "a tune of CNN clicks its row and meets the site's refusal");
    assert.deepEqual(fiosProvider.getCachedChannels()?.map((channel) => channel.channelSelector), ["HLN"], "and the tune's read lists the channel the site plays");
  });
});

describe("Fios TV resolution", () => {

  test("resolves a sign, its HD form and a bare number to one station's channel row", async (t) => {

    t.mock.method(LOG, "warn", () => { /* The not-found diagnostic is not under test here. */ });

    assert.equal(await resolvedRow("CNN"), "0600", "the sign resolves to the CNN group's HD row");
    assert.equal(await resolvedRow("cnn hd"), "0600", "and so does its HD sign, in any case");
    assert.equal(await resolvedRow("600"), "0600", "and the HD row's number given without its leading zero");
    assert.equal(await resolvedRow("1541"), "0600", "and the number of the station's second SD row");
    assert.equal(await resolvedRow("FOXNEWS"), "0618", "the SD sign resolves to the FOXNEWS group's HD row");
    assert.equal(await resolvedRow("FoxNewsHD"), "0618", "and so does the HD station's own sign");
    assert.equal(await resolvedRow("foxnews hd"), "0618", "and the SD sign with the HD marker added");
    assert.equal(await resolvedRow("618"), "0618", "and the HD row's number");
    assert.equal(await resolvedRow("CNN ESP"), null, "a station the account is not entitled to resolves to nothing");
  });

  test("resolves a station that lists its SD row first to its HD row", async () => {

    assert.equal(await resolvedRow("BIGN"), "0650", "the station's HD row is its channel row");
  });

  test("resolves a network name to its affiliate, the first in lineup order, after every exact sign", async (t) => {

    t.mock.method(LOG, "warn", () => { /* The not-found diagnostic is not under test here. */ });

    assert.equal(await resolvedRow("CBS"), "0531", "CBS resolves to its affiliate's HD station");
    assert.equal(await resolvedRow("PBS"), "0033", "PBS resolves to the first of two affiliates");
    assert.equal(await resolvedRow("PBS WZZC"), "0037", "and the second's own sign resolves to the second");
    assert.equal(await resolvedRow("FOX"), "0039", "FOX resolves to the affiliate rather than to FOX Weather");
    assert.equal(await resolvedRow("FOX Weather"), "0114", "FOX Weather resolves to the national");
    assert.equal(await resolvedRow("CNBC"), "0602", "CNBC resolves to CNBC, never to CNBC WRL");
  });

  test("resolves a sign two stations share to the station of its first row", async () => {

    assert.equal(await resolvedRow("STZESH"), "0856", "the shared sign stays with the first entry in lineup order");
    assert.equal(await resolvedRow("STARZ Encore Espanol"), "0863", "while the second keeps its own full name");
  });
});

describe("Fios TV tune flow", () => {

  test("reads the lineup, clicks the channel's current program, clicks Watch now and waits for the player", async (t) => {

    const info = t.mock.method(LOG, "info", () => { /* Any INFO line is read from the mock's calls. */ });
    const fake = makeGuidePage();

    const result = await fiosProvider.strategy.execute(fake.page, fiosProfile("CNN"));

    assert.deepEqual(result, { success: true }, "the tune succeeds once the player mounts");
    assert.equal((fake.selectorWaits[0]?.args[1] as { timeout?: number }).timeout, 0, "after a first-rows wait the shared guide wait bounds, its own timer off");
    assert.deepEqual(fake.evaluations.map(pageFunctionName), [ "readFiosLineup", "closeFiosDialogs", "isFiosDialogOpen", "scrollFiosRowIntoView",
      "clickFiosProgramCell", "advanceFiosProgramCard", "isFiosPlayerMounted" ], "every step runs once, in order");
    assert.match(String(fake.evaluations[3]?.args[1]), /data-attr="s0600"/, "on the CNN group's HD row");
    assert.deepEqual(info.mock.calls.map((call) => call.arguments[0]), [], "and a close that answers no dialog reports no dismissal");
  });

  test("waits for the channel's row and its program cell however late the guide renders them, then tunes", async () => {

    const fake = makeGuidePage({ onWaitForSelector: (call, index): void => {

      // The guide's first rows are there at once, and every later wait is held open for the row to answer late.
      if(index === 0) {

        call.resolve({});
      }
    } });
    const evaluated = (name: string): boolean => fake.evaluations.some((call) => pageFunctionName(call) === name);
    const tune = fiosProvider.strategy.execute(fake.page, fiosProfile("CNN"));
    const rowWait = await selectorWaitAt(fake, 1);

    await immediate();

    assert.match(String(rowWait.args[0]), /data-attr="s0600"\]$/, "the row wait names the CNN group's HD row");
    assert.deepEqual(Object.keys(rowWait.args[1] as object), [ "signal", "timeout" ], "through the shared guide wait's slice signal");
    assert.equal((rowWait.args[1] as { timeout: number }).timeout, 0, "its own timer off, so the shared guide wait bounds it");
    assert.equal(evaluated("scrollFiosRowIntoView"), false, "nothing scrolls while the row is unrendered");

    rowWait.resolve({});

    const cellWait = await selectorWaitAt(fake, 2);

    await immediate();

    assert.equal(cellWait.args[0], String(rowWait.args[0]) + " .schedule-prog", "the cell wait reads the row that was scrolled");
    assert.deepEqual(cellWait.args[1], { timeout: CONFIG.streaming.videoTimeout }, "under the video timeout");
    assert.equal(evaluated("scrollFiosRowIntoView"), true, "the row is scrolled once it renders");
    assert.equal(evaluated("clickFiosProgramCell"), false, "and nothing is clicked while the cell is unrendered");

    cellWait.resolve({});

    assert.deepEqual(await tune, { success: true }, "the tune succeeds once the row and the cell render");
  });

  test("fails naming the step when the channel's row or its program cell never renders", async () => {

    const failingAt = (failing: number): FakePage => makeGuidePage({ onWaitForSelector: (call, index): void => {

      if(index === failing) {

        call.reject(new Error("Waiting for the selector timed out."));

        return;
      }

      call.resolve({});
    } });
    const rowless = failingAt(1);
    const cellless = failingAt(2);
    const rowResult = await fiosProvider.strategy.execute(rowless.page, fiosProfile("CNN"));
    const cellResult = await fiosProvider.strategy.execute(cellless.page, fiosProfile("CNN"));

    assert.equal(rowResult.success, false, "a row that never renders fails the tune");
    assert.match(rowResult.reason ?? "", /row for CNN at channel 0600/, "naming the row");
    assert.equal(rowless.evaluations.some((call) => pageFunctionName(call) === "scrollFiosRowIntoView"), false, "without scrolling");
    assert.equal(cellResult.success, false, "and so does a cell that never renders");
    assert.match(cellResult.reason ?? "", /never rendered the current program for CNN/, "naming the program");
    assert.equal(cellless.evaluations.some((call) => pageFunctionName(call) === "clickFiosProgramCell"), false, "without clicking");
  });

  test("closes the dialogs over the guide before the click and reports the dismissal", async (t) => {

    const info = t.mock.method(LOG, "info", () => { /* The dismissal line is read from the mock's calls. */ });
    const fake = makeGuidePage({ closed: 1 });

    const result = await fiosProvider.strategy.execute(fake.page, fiosProfile("CNN"));

    assert.deepEqual(result, { success: true }, "the tune goes on once the guide is clear");
    assert.deepEqual(fake.evaluations.map(pageFunctionName).slice(1, 4), [ "closeFiosDialogs", "isFiosDialogOpen", "scrollFiosRowIntoView" ],
      "the close runs first, then the wait for the guide to clear, then the row's scroll");
    assert.deepEqual(info.mock.calls.map((call) => call.arguments[0]), ["Automatically dismissed an interstitial modal."], "reported once at INFO");
  });

  test("clicks the close button of every dialog open over the guide and counts the dialogs it closed", async () => {

    const fake = makeGuidePage();

    await fiosProvider.strategy.execute(fake.page, fiosProfile("CNN"));

    // The row runs the close the strategy hands the page against a document, because the double answers it by name without running it.
    const close = firstOf(fake.evaluations.filter((call) => pageFunctionName(call) === "closeFiosDialogs"), "close evaluate").args[0] as () => number;

    withGuideDialogs((closed) => {

      const count = close();

      assert.deepEqual(closed, [ "default-channel", "notification", "program-card" ], "every open dialog's own close button is clicked, and no hidden dialog's");
      assert.equal(count, 3, "and the count it returns is the number of shown dialogs with a close button");
    }, SKIPPED_DIALOGS);
  });

  test("fails at once with the card's own first line when the card refuses the channel", async () => {

    const fake = makeGuidePage({ card: { kind: "refused", line: "In home only" } });

    const result = await fiosProvider.strategy.execute(fake.page, fiosProfile("CNN"));

    assert.equal(result.success, false, "a refused channel fails the tune");
    assert.match(result.reason ?? "", /In home only/, "naming the card's first line");
    assert.equal(fake.evaluations.some((call) => pageFunctionName(call) === "isFiosPlayerMounted"), false, "without waiting for a player");
  });

  test("a tune whose entitled fold yields nothing keeps the held lineup and tunes from it", async () => {

    // A tune reads the lineup and repopulates the cache from it, but a fold that keeps no row writes nothing, so the channel resolves from the lineup the cache
    // already holds and the tune goes on to the player.
    const held = await discoverFixture();
    const fake = makeGuidePage({ lineup: fixtureRead([]) });

    const result = await fiosProvider.strategy.execute(fake.page, fiosProfile("CNN"));

    assert.deepEqual(result, { success: true }, "the tune succeeds from the held lineup");
    assert.match(String(fake.evaluations[3]?.args[1]), /data-attr="s0600"/, "on the CNN group's HD row the held lineup names");
    assert.deepEqual(fiosProvider.getCachedChannels(), held, "and the held lineup stands, entry for entry");
  });

  test("a tune's read replaces the cached lineup, dropping a channel the read lacks", async () => {

    await fiosProvider.strategy.execute(makeGuidePage().page, fiosProfile("CNN"));

    assert.ok(channelBySelector(fiosProvider.getCachedChannels() ?? [], "FOXNEWS"), "precondition: the first tune cached the fixture lineup, FOXNEWS with it");

    // The second read keeps the CNN group's stations and HLN's entitled, so the tune still finds CNN while FOXNEWS leaves the lineup.
    const second = makeGuidePage({ lineup: fixtureRead([ "10142", "58646", "90101" ]) });

    assert.deepEqual(await fiosProvider.strategy.execute(second.page, fiosProfile("CNN")), { success: true }, "the second tune succeeds");
    assert.deepEqual(fiosProvider.getCachedChannels()?.map((channel) => channel.channelSelector), [ "CNN", "HLN" ],
      "and its read replaced the cached lineup, dropping FOXNEWS");
  });

  test("leaves with a lineup read's own failure and with the stream's end as raised, neither read as an unavailable guide", async (t) => {

    // Only the guide wait's give-up reads as a lineup that never landed. A read that fails on its own, and a wait the tune's stream ended, say nothing about
    // whether the guide rendered, so each leaves the tune as raised rather than as the unavailable guide a reload would be spent on.
    const failing = makeGuidePage({ onLineupRead: (call) => { call.reject(new Error("The guide's store could not be read.")); } });

    await assert.rejects(fiosProvider.strategy.execute(failing.page, fiosProfile("CNN")), { message: "The guide's store could not be read." },
      "the read's own failure leaves the tune");

    const stream = new AbortController();

    registerAbortController("fios-lineup-stream", stream);
    t.after(() => { unregisterAbortController("fios-lineup-stream"); });

    const ended = makeGuidePage({ onLineupRead: () => { stream.abort(new Error("The stream ended.")); } });

    await assert.rejects(runWithStreamContext({ streamId: "fios-lineup-stream" }, async () => fiosProvider.strategy.execute(ended.page, fiosProfile("CNN"))),
      { message: "The stream ended." }, "and a lineup wait the stream ended leaves the tune with the stream's reason");
  });

  test("reports an unavailable guide when its rows never render", async () => {

    const fake = makeGuidePage({ rowWaitFails: true });

    const result = await fiosProvider.strategy.execute(fake.page, fiosProfile("CNN"));

    assert.equal(result.success, false, "the tune fails");
    assert.equal(result.guideUnavailable, true, "as the transient failure a reload cures");
    assert.equal(fake.evaluations.length, 0, "before any read of the page");
  });
});

describe("Fios TV's guide waits", () => {

  test("a walk whose guide is still loading holds its row wait past the video timeout, to the walk's budget", async (t) => {

    // A document still loading is progress, so the shared guide wait holds the walk's wait until the walk's own budget ends it, and the walk answers nothing.
    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const fake = makeFakePage({ documentReadyState: "interactive" });

    const { channels } = await settleOnMockTimers(fiosProvider.discoverChannels(fake.page), { maxSteps: 200, stepMs: 500, timers: t.mock.timers });

    assert.deepEqual(channels, [], "the walk answers nothing");
    assert.equal(Date.now(), DISCOVERY_WALK_TIMEOUT, "once the walk's budget ended its wait, past the video timeout");
  });

  test("a walk whose store never holds the lineup holds its lineup read past the video timeout, to the walk's budget", async (t) => {

    // The rows render but the store answers no lineup while the document still loads, so the shared guide wait holds the read to the walk's budget.
    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const fake = makeFakePage({ documentReadyState: "interactive", onEvaluate: (call) => { call.resolve(null); }, onWaitForSelector: (call) => { call.resolve({}); } });

    const { channels } = await settleOnMockTimers(fiosProvider.discoverChannels(fake.page), { maxSteps: 200, stepMs: 500, timers: t.mock.timers });

    assert.deepEqual(channels, [], "the walk answers nothing");
    assert.equal(Date.now(), DISCOVERY_WALK_TIMEOUT, "once the walk's budget ended its lineup read, past the video timeout");
  });
});
