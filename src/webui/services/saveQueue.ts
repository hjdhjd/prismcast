/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * saveQueue.ts: The Services tab's save queue and what it keeps: the one queue every write placing the Services panel goes through, the list a change settles
 * before it saves, the record of the service list and the panel the server last accepted, and the placing of that panel.
 */

import type { Answer, RequestSteps, SendOptions } from "../kit/answers.ts";
import { CHANNELS_SUBTAB_GROUP, panelIdOf } from "../../routes/root/tabGroups.shared.ts";
import { LOGIN_NOTE_OPEN_CLASS, SERVICE_CONTROL, leaveNoticeLabel, serviceControlSelector } from "../../routes/config/channels/servicesPanel.shared.ts";
import { SESSION_STORAGE, safeStorageSetJson, safeStorageTakeJson } from "../kit/storage.ts";
import type { ServiceList, ServiceListChange } from "../kit/rankedRows/serviceList.ts";
import type { ServiceOrderBody, ServiceOrderSave, ServicesPanelRead } from "../../routes/config/channels/endpoints/service.shared.ts";
import { ancestorOf, attributeOf, elementIn, pageElement, placeMarkup } from "../kit/dom.ts";
import { failureOutcomes, postJson, sendBodiless, showPersistenceWarning } from "../kit/answers.ts";
import { findCounterpart, isDisabled } from "../kit/focus.ts";
import { html, markupOf } from "../../utils/rules/markup.shared.ts";
import { ACTIONS } from "../../routes/kit/clientActions.shared.ts";
import type { ChannelTagSet } from "../../routes/config/channels/servicesPanel.shared.ts";
import type { Markup } from "../../utils/rules/markup.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { PLAYLIST_HINT } from "../../routes/config/channels/http/playlistHint.shared.ts";
import type { RestoreBody } from "../../routes/config/http/signedRecord.shared.ts";
import type { RestoreLanding } from "../kit/undo.ts";
import { SERVICE_DISPLAY } from "../../routes/kit/components.shared.ts";
import type { SuccessEnvelope } from "../../routes/config/http/envelope.shared.ts";
import { announce } from "../kit/announce.ts";
import { channelTable } from "../kit/channelTable/channelTable.ts";
import { createServiceList } from "../kit/rankedRows/serviceList.ts";
import { glideRows } from "../kit/rankedRows/rowReorder.ts";
import { processServiceDisplays } from "../kit/render.ts";
import { readJsonAttribute } from "../kit/pageData.ts";
import { registerAction } from "../kit/actions/actionRegistry.ts";
import { restoreOutcomes } from "../kit/undo.ts";
import { setDisclosure } from "../kit/controls.ts";
import { showToast } from "../kit/toast.ts";

/* Every write whose answer places the Services panel goes through this one queue, one request at a time. Each route draws its panel and its patch right after its
 * own write, so requests out together could land in any order and leave the page on whichever answer landed last, a panel or a row drawn before a write the page
 * had already sent. One at a time, each answer is drawn after every write ahead of it, so each landing applies its record and its patch as it lands, and the queue
 * places a panel drawn after them all once nothing is out or waiting.
 *
 * The queue alone reads whether a save went through: an answer whose success is true lands, any other answer is a refusal, and a request that fails, one its time
 * limit ended among them, is a failure. An entry carries the request it makes, given the options of its turn, what its landing does, what its refusal says and
 * what its failed request says, and a control's entry also carries the restore that puts its boxes back while no list is saved and a mark that its failed request
 * reads the panel afresh. Its promise resolves once that has run, once the queue has discarded it, or once the page going has sent it. A kind that merges finds
 * its own waiting entry and changes it in place, so a newer value keeps the place of the one it replaces. An entry saving the list itself sends a settling list
 * first, so no list the tab still holds goes out after the one it saves. The queue moves on however applying an outcome ends, and a throw while applying one is
 * reported as itself, because the save it answers has settled.
 *
 * A save that does not go through ends everything behind it, because the changes waiting were made on a tab showing that save as done, and which of them still
 * stands on what the server holds is not the page's to tell: nothing waiting is sent and a settling list is dropped with its timer. Once a list is saved, where
 * the tab showed a change ahead of the server it goes back to the panel last accepted, which holds every control as the server last answered it, and with none
 * saved each control's restore puts its boxes back. A control's save whose request fails puts nothing back, because the server may have taken it before the
 * request failed: the queue sends one read of the Services panel in its place, ahead of any change made after it, however many saves the failure discarded, and
 * that read's landing places the panel the server holds. While the read is out the queue holds any panel, so no control goes back before it lands, and a read
 * that does not go through puts back what the failure would have. The save says why, and then each kind it discarded says once, through its own failed-request
 * words, that an earlier save failed, while the read says nothing of its own. An entry that merges with nothing always says so itself, because its caller's
 * surface waits on it.
 *
 * The queue's facts, the save that is out, the saves waiting, the settling list, the held row, the held panel, the unsaved arrangement, the record of the list and
 * the record of the panel, are independent facts that hold together in every combination, so each is its own, changed only by the functions here that change it.
 */

/**
 * A write the Services tab's save queue sends: the request, given the options of its turn, and a request's steps for each way it ends, what its landing does,
 * what its refusal says and what its failed request says. The queue alone reads whether the write went through: an answer whose success is true lands, any other
 * answer is a refusal, and a request that fails, past the queue's time limit among them, is a failure.
 */
export interface ServicesSave<Fields extends object> extends RequestSteps<Fields, void> {

  // Sends the request with the options of its turn.
  readonly post: (options: SendOptions) => Promise<Answer<Fields>>;

  // Whether the write saves the service list itself, so the queue sends a list the tab still holds first, as none when absent.
  readonly savesList?: boolean;
}

/**
 * What a landed write hands the Services tab: the list it wrote, which becomes the record, the panel and its link, and the patch of the rows the write moved, each
 * absent where the write carries none.
 */
export type SavedOrderLanding = Partial<ServiceOrderSave> & Pick<SuccessEnvelope, "patch">;

/**
 * A kind of change to the service list: a box checked or unchecked, a row moved, or the first save of a list, Save My Order's.
 */
export type OrderChange = "first" | ServiceListChange;

/**
 * The route a control of the tab that saves as it changes posts to, which tells its entries apart from every other kind.
 */
export type ControlRoute = "/config/automatic-login" | "/config/automatic-ranking" | "/config/service-anchors";

/**
 * A control of the tab that saves as it changes, as createImmediateSave builds it.
 */
export interface ImmediateSave {

  // Saves a change of the control a key names, a change waiting for the same key taking its place.
  readonly save: (key: string, value: boolean) => void;
}

/**
 * What a control of the tab that saves as it changes gives the queue, each read as its entry is made.
 */
export interface ImmediateSaveOptions {

  // The body a change posts.
  readonly body: (key: string, value: boolean) => Readonly<Record<string, unknown>>;

  // The words a failure of a key opens with.
  readonly failure: (key: string) => string;

  // What puts the control's boxes back to what the server last answered while no list is saved, for a control whose boxes stand then.
  readonly restore?: () => void;

  // The route a change posts to.
  readonly url: ControlRoute;
}

/**
 * What an answer does once the queue applies it: its landing, or its refusal.
 */
interface Answered {

  // Runs the landing or the refusal.
  readonly apply: () => void;

  // Whether the answer's success is true.
  readonly landed: boolean;
}

/**
 * What every entry of the queue carries.
 */
interface QueuedBase {

  // What a request that fails does.
  readonly fail: RequestSteps<object, void>["fail"];

  // Whether a request that fails reads the Services panel afresh in place of the put-back, as a control's does.
  readonly readsPanelOnFailure?: boolean;

  // What puts a control's boxes back while no list is saved.
  readonly restore?: () => void;

  // Whether the entry saves the list itself.
  readonly savesList?: boolean;

  // Sends the request with the options of its turn and reads its answer into what the answer does.
  readonly send: (options: SendOptions) => Promise<Answered>;
}

/**
 * A save of the service list, the newest list and the kinds of change it covers gathering on it while it waits.
 */
interface ListSave extends QueuedBase {

  readonly changes: Set<OrderChange>;
  readonly kind: "list";
  services: readonly string[];
}

/**
 * A save of one control of the tab, keyed by the service or the setting it saves, the newest value taking the place of a waiting one.
 */
interface ControlSave extends QueuedBase {

  readonly key: string;
  readonly kind: ControlRoute;
  value: boolean;
}

/**
 * The read of the Services panel the queue sends after a control's failed request.
 */
interface PanelRead extends QueuedBase {

  readonly kind: "panel";
}

/**
 * A write of another feature, which merges with nothing and names no kind.
 */
interface WriteSave extends QueuedBase {

  readonly kind?: undefined;
}

/**
 * An entry of the queue.
 */
type QueuedSave = ControlSave | ListSave | PanelRead | WriteSave;

/**
 * How a sent save ended: its answer, or the error its request failed with.
 */
type SaveOutcome = { readonly answered: Answered } | { readonly error: unknown };

/**
 * The list a change on the Services tab made, until it settles: the newest list, the kinds of change it covers and its timer.
 */
interface SettlingOrder {

  readonly changes: Set<OrderChange>;
  services: readonly string[];
  timer: Nullable<number>;
}

/**
 * What a list save that the page going left unsent keeps in session storage for the next page.
 */
interface UnsentOrder {

  readonly at: number;
  readonly changes: readonly OrderChange[];
  readonly services: readonly string[];
}

/**
 * What the Services tab's start-up finds on the page and builds over it: the panel's section and the list its rows make up.
 */
interface ServicesPanel {

  readonly list: ServiceList;
  readonly section: HTMLElement;
}

/**
 * What each kind of change says once its save lands.
 */
export const ORDER_SAVE_TOASTS: Readonly<Record<OrderChange, string>> = {

  check: "Your services are saved." + PLAYLIST_HINT,
  first: "Your order is saved.",
  move: "Your order is saved. New tunes follow it, and running streams stay as they are."
};

// The kinds of change, strongest first, so a run of saves says what its strongest change asks of the user.
const CHANGE_STRENGTH: readonly OrderChange[] = [ "first", "check", "move" ];

/**
 * The words a save of the service list that does not go through opens its sentence with, on every surface the list saves from.
 */
export const LIST_SAVE_FAILURE = "Failed to save your services";

// What a list save that does not go through says: its refusal, and its failed request, its own or that of a list the queue discarded behind an earlier one, a
// settling list among them.
const ORDER_SAVE_FAILURE = failureOutcomes(LIST_SAVE_FAILURE);

/**
 * How long the Services tab's list stands unchanged before it saves.
 */
export const ORDER_SETTLE_MS = 750;

// How long a save of the queue may stay out before it fails as a failed request does, so one hung save cannot hold every later write of the tab. A control's save
// whose request fails, past its limit among them, reads the Services panel afresh, so the control shows what the server holds whether or not the server took the
// save.
const SAVE_TIME_LIMIT_MS = 10000;

// How long a list the page going left unsent stays the next page's to save.
const UNSENT_ORDER_MS = 5000;

// The session storage key the page going leaves an unsent list under.
const UNSENT_ORDER_KEY = "unsentServiceOrder";

// The Services panel's section and its list, once the tab has started.
let panel: Nullable<ServicesPanel> = null;

/* The service list the server last accepted: the one the served panel carries as the page loads, and then the one each save that lands answers with. A record that
 * reads not chosen also takes the list of a placed panel that carries one, because an answer about channels' own orders names no list and its panel can still show
 * one another page saved, or one the server took after this page's save ran out of time, and a record left empty under those rows would have the next change save
 * nothing. A record holding a list stands until a save that lands names another, whatever panel is placed, a panel put back after a refused save among them.
 * Every read of the accepted list goes through this record, here or through readSavedServiceOrder. The rows and boxes are read to compose the list a change saves
 * and to carry an arrangement no save has carried over a placed panel. An empty record is the list a user has not chosen, and the record is unknown until the
 * tab's start-up reads it from the served panel.
 */
let savedServiceOrder: Nullable<readonly string[]> = null;

// The panel the server last answered, which a save that does not land puts back once a list is saved, whether the rows are standing in its place until it can be
// placed, and whether the rows hold ticks or an order the user made while no list is saved, which no save has carried.
let acceptedServicesPanel: Markup = html();
let isPanelHeld = false;
let hasUnsavedArrangement = false;

// The save that is out and the saves waiting behind it, in the order they go.
let outSave: Nullable<QueuedSave> = null;
let waitingSaves: QueuedSave[] = [];

// The resolve of each entry's promise, which the queue runs once the entry's outcome has run, the queue has discarded it, or the page going has sent it.
const landings = new WeakMap<QueuedSave, () => void>();

// The list a change made, until it settles, and whether a row is held, which holds that list's timer off.
let settlingOrder: Nullable<SettlingOrder> = null;
let isRowHeld = false;

/**
 * Reads the Services panel's section and its list.
 * @returns The section and the list.
 * @throws An Error when the Services tab has not started.
 */
function servicesPanel(): ServicesPanel {

  if(!panel) {

    throw new Error("The Services tab has not started.");
  }

  return panel;
}

/**
 * Reads the record of the service list the server last accepted.
 * @returns The record.
 * @throws An Error when the Services tab has not started.
 */
function savedOrder(): readonly string[] {

  if(!savedServiceOrder) {

    throw new Error("The Services tab has not started.");
  }

  return savedServiceOrder;
}

/**
 * Reads the Services panel's section, the element every read of the tab's rows goes through.
 * @returns The section.
 * @throws An Error when the Services tab has not started.
 */
export function servicesSection(): HTMLElement {

  return servicesPanel().section;
}

/**
 * Reads the panel the server last answered, which the put-back places.
 * @returns The panel's markup.
 */
export function readAcceptedServicesPanel(): Markup {

  return acceptedServicesPanel;
}

/**
 * Reads a copy of the service list last accepted, which the Setup Wizard shows as a user opens it and Browse Channels offers its services from, so a caller's change
 * never reaches the record.
 * @returns The list.
 * @throws An Error when the Services tab has not started.
 */
export function readSavedServiceOrder(): string[] {

  return [...savedOrder()];
}

/**
 * Reads the list the section's panel carries, the server's record as that panel was drawn.
 * @param section - The Services panel's section.
 * @returns The list, empty when the panel carries none.
 */
function readPanelOrder(section: HTMLElement): readonly string[] {

  // The server writes the panel's list as a JSON array of service tags.
  return readJsonAttribute<readonly string[]>(elementIn(section, "[data-service-order]", HTMLElement), "data-service-order");
}

/**
 * Finds a service's row among a panel's rows, comparing each row's tag with the service rather than building a selector from it, so a tag can match its own row
 * or none.
 * @param root - The node the rows stand in.
 * @param tag - The service's tag.
 * @returns The row, or undefined with none.
 */
export function serviceRowOf(root: ParentNode, tag: string): HTMLElement | undefined {

  return Array.from(root.querySelectorAll<HTMLElement>(".service-row")).find((row) => attributeOf(row, "data-tag") === tag);
}

/**
 * Reads the tag of the service whose row an element stands in, the inverse of serviceRowOf.
 * @param element - A control or note inside a service row.
 * @returns The service's tag.
 * @throws An Error when the element stands in no service row, or the row carries no tag.
 */
export function serviceTagOf(element: Element): string {

  return attributeOf(ancestorOf(element, ".service-row", HTMLElement), "data-tag");
}

/**
 * Reads a service row's icon element and what it was drawn from, the row's service and name with the element's domain and icon address, so a placed panel can tell
 * a row that would draw the same icon again. An image that gave up on every address reads apart from one a new row would draw, so that row draws its own and tries
 * the addresses again.
 * @param row - The row.
 * @returns The icon and the key of what it was drawn from.
 */
function iconOf(row: HTMLElement): { readonly icon: HTMLElement; readonly key: string } {

  const { attributes, className } = SERVICE_DISPLAY;
  const icon = elementIn(row, "." + className, HTMLElement);
  const gaveUp = icon.querySelector("img")?.hidden === true;
  const drawnFrom = [ attributeOf(row, "data-tag"), attributeOf(row, "data-name"), icon.getAttribute(attributes.domain), icon.getAttribute(attributes.iconUrl) ];

  return { icon, key: JSON.stringify([ ...drawnFrom, gaveUp ]) };
}

/**
 * Recounts a leave notice for a list: the sentence of what the list would leave out, from the channels the notice carries, and the notice hidden when the sentence
 * is empty. A sentence other than the one the person last heard is spoken once to a screen reader through the page's announcer, and a recount that leaves that
 * sentence as it was, or empties it, says nothing.
 * @param root - The node the notice stands in, the Services panel or the upgrade prompt.
 * @param services - The list.
 * @param heard - The sentence the person last heard, the notice's own text by default. A placed panel carries the sentence the server rendered for its own order,
 * which the person never heard over an arrangement no save has carried, so its placing passes the sentence the notice showed before it.
 */
export function recountLeaveNotice(root: ParentNode, services: readonly string[],
  heard: Nullable<string> = elementIn(root, ".service-leave-text", HTMLElement).textContent): void {

  const notice = elementIn(root, ".service-leave-notice", HTMLElement);
  const text = elementIn(notice, ".service-leave-text", HTMLElement);

  // The server writes the notice's channels as a JSON array of tag sets.
  const sets = readJsonAttribute<readonly ChannelTagSet[]>(notice, "data-channel-tag-sets");
  const label = leaveNoticeLabel({ chosen: savedOrder().length > 0, services, sets });
  const changed = (label !== "") && (label !== heard);

  notice.hidden = (label === "");
  text.textContent = label;

  // The notice shows before it speaks, so a screen reader reads the words against a notice on the page.
  if(changed) {

    announce(notice, { words: label });
  }
}

/* Place a panel the server rendered and keep the focus on the control it was on: the same control of the same service, with a grip whose row has left the ranked
 * list its box, or the control of the same id, which the automatic-ranking switch is. A focus on a control the new panel does not hold, Save My Order or Reset among
 * them, goes to the list's first enabled control rather than falling to the page. Each row glides from where the row of its tag stood on screen, so a save landing
 * inside a glide carries it on from there, and a row standing where it stood draws nothing. The caller runs the icon pass, once it has placed everything its answer
 * carries.
 *
 * New rows would end a hold the user has begun or undo a change the server has not seen, so while a row is held, a list is settling, or a save is out or waiting,
 * the markup only becomes the accepted panel and the rows stand. With a landing to come that landing places its own panel, and with none the save queue places the
 * accepted one as it drains, or the hold's end does.
 *
 * While no list is saved, a panel that itself carries none lands around the ticks and the order the user has made: the new rows take the arrangement the rows held
 * before the focus and the glide read them, and the notice recounts for it against the sentence it showed before the panel landed, so a sentence the person has
 * heard is not spoken again. A reset, an Undo or a profile write therefore brings what it changed and leaves an arrangement only Save My Order can save, however its
 * panel comes to be placed, at its landing, at a hold's end or after a save that failed. Rows the user has not touched take the panel's own arrangement, which
 * follows the logins the server has recorded since, and a panel carrying a list ends the unsaved arrangement, because the server then holds the list to show.
 *
 * A panel carries the own-order count of its own render, which a panel a hold kept, or one put back after a failed save, can carry behind a count the page has
 * applied since, so the channel table writes the newest count over it as it lands.
 *
 * A new row takes the icon its service's row already drew wherever the panel would draw the same one, because every save's answer brings a whole panel and an image
 * built again loads again, which shows as a flicker down the list with each change. A row whose name, domain or icon address moved draws its own.
 *
 * A note the user opened under a service's automatic login switch stays open on the new row of its tag, because the switch's own save brings a whole panel and a
 * person reads the note before turning the switch on. The notes open before the icons, the focus and the glide read the rows, so a row below an open note glides
 * from where it stood to where it stands. A row the new panel holds no switch for carries nothing.
 *
 * A new row takes the login button its service's row already held, because the panel placed, one a hold kept above all, can be older than the last login change
 * the status stream wrote into the buttons, and the stream sends each change once. A change newer than the buttons the panel carries reaches them on the stream's
 * own event for it, and a verified login's lapse, which raises no event of its own, reaches them at the next refresh of the view the server keeps, a health event's
 * or a connecting page's snapshot among them. The button carries its control mark, so a focused one takes the focus back as every control does.
 */
function placeServicesPanel(markup: Markup): void {

  acceptedServicesPanel = markup;
  isPanelHeld = isRowHeld || Boolean(settlingOrder) || isSavePending();

  if(isPanelHeld) {

    return;
  }

  const { list, section } = servicesPanel();
  const kept = hasUnsavedArrangement ? list.order() : null;
  const active = section.contains(document.activeElement) ? document.activeElement : null;
  const tag = active?.closest(".service-row")?.getAttribute("data-tag");
  const control = active?.getAttribute(SERVICE_CONTROL.attribute);
  const id = active?.id;
  const tops = new Map(Array.from(section.querySelectorAll<HTMLElement>(".service-row"), (old) => [ attributeOf(old, "data-tag"), old.getBoundingClientRect().top ]));
  const icons = new Map(Array.from(section.querySelectorAll<HTMLElement>(".service-row"), iconOf).map(({ icon, key }) => [ key, icon ]));
  const logins = new Map(Array.from(section.querySelectorAll("[data-service-login]"), (place) => [ attributeOf(place, "data-service-login"), place ]));
  const openNotes = Array.from(section.querySelectorAll("." + LOGIN_NOTE_OPEN_CLASS), serviceTagOf);
  const heard = section.querySelector(".service-leave-text")?.textContent ?? null;

  placeMarkup(section, markup);

  const placed = readPanelOrder(section);

  if(savedOrder().length === 0) {

    savedServiceOrder = placed;
  }

  hasUnsavedArrangement &&= (placed.length === 0);

  if(kept && hasUnsavedArrangement) {

    list.show(kept);
    recountLeaveNotice(section, list.order(), heard);
  }

  for(const open of openNotes) {

    const login = serviceRowOf(section, open)?.querySelector(".service-login");

    if(login) {

      setDisclosure(login, { button: elementIn(login, "[aria-controls]", HTMLElement), open: true, openClass: LOGIN_NOTE_OPEN_CLASS });
    }
  }

  channelTable.drawOwnOrders();

  const rows = Array.from(section.querySelectorAll<HTMLElement>(".service-row"));

  for(const { icon, key } of rows.map(iconOf)) {

    const drawn = icons.get(key);

    if(drawn) {

      icon.replaceWith(drawn);
    }
  }

  for(const place of Array.from(section.querySelectorAll("[data-service-login]"))) {

    const held = logins.get(attributeOf(place, "data-service-login"));

    if(held) {

      place.replaceWith(held);
    }
  }

  const row = rows.find((next) => attributeOf(next, "data-tag") === tag);

  // A focused control that carries its row's mark goes to its counterpart in its row's new copy, by the kit's rule. A control carrying no mark, such as a risk
  // line's link, and a counterpart the new panel disables or hides fall to the panel's own order: the row's box, the element of the same id, then the first
  // enabled row control, because a hidden control takes no focus and the focus would fall to the page's body. The default focus scrolls the control into view.
  if(active) {

    const counterpart = control ? findCounterpart(active, { mark: SERVICE_CONTROL.attribute, within: row ? [row] : [] }) : null;
    const controls = [ counterpart, row?.querySelector<HTMLElement>(serviceControlSelector(SERVICE_CONTROL.marks.box)), id ? document.getElementById(id) : null ];
    const first = section.querySelector<HTMLElement>(".service-row button:not(:disabled), .service-row input:not(:disabled)");

    (controls.find((next) => next && !isDisabled(next) && next.checkVisibility()) ?? first)?.focus();
  }

  glideRows({ moved: row, rows, topOf: (next) => tops.get(attributeOf(next, "data-tag")) });
}

// Place the accepted panel a hold kept waiting, and draw its icons. Whatever still holds it keeps it waiting, for that hold's end or that save's landing to place.
function releaseServicesPanel(): void {

  if(!isPanelHeld) {

    return;
  }

  placeServicesPanel(acceptedServicesPanel);
  processServiceDisplays();
}

/**
 * Shows an answer a list write landed with: the list it wrote becomes the record, its panel and link take their places, and the rows follow from the patch, which
 * holds every row whose walk the write moved, so the page holds no pass of its own over them. The icon pass runs last, over whatever the answer placed. This is the
 * one function a landed list write goes through: the tab's own saves call it, and so does the Setup Wizard's service step, which saves the list itself. An answer
 * about channels' own orders carries no list, and a record reading not chosen then takes the list its panel carries. The link carries the count of its render,
 * which can be older than a count the page has applied from another save, so the channel table writes the newest count over it, as it does over a placed panel.
 * @param answer - The landed answer.
 */
export function applySavedServiceOrder(answer: SavedOrderLanding): void {

  if(answer.services) {

    savedServiceOrder = answer.services;
  }

  if(answer.panelHtml) {

    placeServicesPanel(answer.panelHtml);
  }

  if(answer.linkHtml) {

    placeMarkup(pageElement("#services-link-row", HTMLElement), answer.linkHtml);
    channelTable.drawOwnOrders();
  }

  if(answer.patch) {

    channelTable.applyPatch(answer.patch);
  }

  processServiceDisplays();
}

// Whether a save is out or waiting.
function isSavePending(): boolean {

  return Boolean(outSave) || (waitingSaves.length > 0);
}

// Whether a list save is out or waiting.
function isListSavePending(): boolean {

  return [ outSave, ...waitingSaves ].some((entry) => entry?.kind === "list");
}

// The list save waiting, if one is.
function waitingListSave(): ListSave | undefined {

  return waitingSaves.find((entry) => entry.kind === "list");
}

// The waiting save of a control's key, if one is.
function waitingControlSave(url: ControlRoute, key: string): ControlSave | undefined {

  for(const entry of waitingSaves) {

    if((entry.kind === url) && (entry.key === key)) {

      return entry;
    }
  }

  return undefined;
}

// Take a waiting save out of the queue.
function dropWaitingSave(dropped: QueuedSave): void {

  waitingSaves = waitingSaves.filter((entry) => entry !== dropped);
}

// What an outcome that says nothing of its own does: the panel read's failure and refusal, which the failure before it has said, and a request the page going
// sent, which no page is left to say anything of.
function saysNothing(): void {

  // Nothing is said.
}

// Resolve an entry's promise.
function resolveLanding(entry: QueuedSave): void {

  landings.get(entry)?.();
}

/**
 * Reads an answer into what it does: its landing when its success is true, and its refusal otherwise.
 * @param answer - The answer.
 * @param land - What the landing does.
 * @param refuse - What the refusal does.
 * @returns What the answer does.
 */
function answeredWith<Fields extends object>(answer: Answer<Fields>, land: RequestSteps<Fields, void>["land"], refuse: RequestSteps<Fields, void>["refuse"]): Answered {

  return (answer.success) ? { apply: (): void => { land(answer); }, landed: true } : { apply: (): void => { refuse(answer); }, landed: false };
}

/**
 * Queues an entry, sending a settling list first for an entry that saves the list itself.
 * @param entry - The entry.
 * @returns A promise that resolves once the entry's outcome has run, the queue has discarded it, or the page going has sent it.
 */
async function queueSave(entry: QueuedSave): Promise<void> {

  if(entry.savesList) {

    sendSettlingOrder();
  }

  const landing = Promise.withResolvers<undefined>();

  landings.set(entry, () => {

    landing.resolve(undefined);
  });
  waitingSaves.push(entry);
  void sendNextSave();

  return landing.promise;
}

/**
 * Sends a write through the save queue, the one way every write placing the Services panel goes out.
 * @param save - The write.
 * @returns A promise that resolves once its landing, its refusal or its failure has run, once the queue has discarded it, or once the page going has sent it.
 */
export async function queueServicesSave<Fields extends object>(save: ServicesSave<Fields>): Promise<void> {

  return queueSave({ fail: save.fail, savesList: save.savesList, send: async (options) => answeredWith(await save.post(options), save.land, save.refuse) });
}

/**
 * Posts an Undo's record back to the restore route of its act through the save queue, as the act itself went, and lands an answer as restoreOutcomes does: the
 * queued twin of the kit's postRestore, for an act whose answer placed the Services panel.
 * @param route - The restore route.
 * @param previous - The signed record the act's answer carried, posted back unread.
 * @param landing - How the restore lands.
 */
export function queueServicesRestore<Fields extends object>(route: string, previous: string, landing: RestoreLanding<Fields>): void {

  void queueServicesSave<Fields>({ ...restoreOutcomes(landing), post: async (options) => postJson<Fields>(route, { previous } satisfies RestoreBody, options) });
}

// Send the next waiting save once the one out has settled.
async function sendNextSave(): Promise<void> {

  const entry = outSave ? undefined : waitingSaves.shift();

  if(!entry) {

    return;
  }

  outSave = entry;

  let outcome: SaveOutcome;

  try {

    outcome = { answered: await entry.send({ signal: AbortSignal.timeout(SAVE_TIME_LIMIT_MS) }) };
  } catch(error) {

    outcome = { error };
  }

  outSave = null;

  if(("answered" in outcome) && outcome.answered.landed) {

    applyOutcome(outcome.answered.apply);
    resolveLanding(entry);

    if(!isSavePending()) {

      releaseServicesPanel();
    }
  } else {

    endSavesBehind(entry, outcome);
  }

  void sendNextSave();
}

// Apply a save's outcome, a throw reported as itself so the queue goes on.
function applyOutcome(apply: () => void): void {

  try {

    apply();
  } catch(error) {

    // eslint-disable-next-line no-console -- The save has settled and its toast said so, so the console alone carries the throw that applying its outcome met.
    console.error("The outcome of a save failed to apply.", error);
  }
}

/* End the queue behind a save that did not go through, as the queue's rule states. Every entry behind it leaves the queue before any failure runs, so the put-back
 * that ends this finds nothing waiting to hold the panel for. A control's failed request sends the read of the panel in the put-back's place, handing it every
 * restore the put-back would run. With a list saved the put-back runs only when the save, or something it discarded, was a change the tab shows ahead of the
 * server: a list, a control, a settling list, or the read, which stands for the failed control's change. Every other failure only releases a panel a hold kept,
 * because the panel last accepted then holds nothing the rows should go back to: a failure carrying no change leaves them on the list the server holds. While no
 * list is saved the server holds none, so a put-back of the panel could only discard an arrangement no save has carried, the one a failed first save sent among
 * them, and the put-back is each restore the ended saves carry, then the release. A panel an earlier landing left waiting for the failed save still lands at that
 * release, around an arrangement the user has made, as any panel placed while no list is saved does.
 */
function endSavesBehind(entry: QueuedSave, outcome: SaveOutcome): void {

  const discarded = waitingSaves;
  const isListSettling = Boolean(settlingOrder);

  waitingSaves = [];
  dropSettlingOrder();
  applyOutcome(() => {

    if("error" in outcome) {

      entry.fail(outcome.error);
    } else {

      outcome.answered.apply();
    }
  });
  resolveLanding(entry);

  const reason = new Error("An earlier save failed.", ("error" in outcome) ? { cause: outcome.error } : undefined);
  const spoken = new Set([entry.kind]);

  for(const behind of discarded) {

    if(!behind.kind || !spoken.has(behind.kind)) {

      applyOutcome(() => {

        behind.fail(reason);
      });
    }

    spoken.add(behind.kind);
    resolveLanding(behind);
  }

  if(isListSettling && !spoken.has("list")) {

    applyOutcome(() => {

      ORDER_SAVE_FAILURE.fail(reason);
    });
  }

  const restores = new Set([ entry, ...discarded ].flatMap(({ restore }) => restore ? [restore] : []));

  if(("error" in outcome) && entry.readsPanelOnFailure) {

    void queueSave(panelRead(restores));

    return;
  }

  if(savedOrder().length === 0) {

    for(const restore of restores) {

      applyOutcome(restore);
    }

    releaseServicesPanel();

    return;
  }

  if(!entry.kind && !isListSettling && !discarded.some((behind) => behind.kind)) {

    releaseServicesPanel();

    return;
  }

  placeServicesPanel(acceptedServicesPanel);
  processServiceDisplays();
}

// The read of the Services panel the queue sends after a control's failed request: an entry posting nothing, whose landing places the panel and its patch as every
// answer carrying the panel lands. It says nothing of its own, since the failure has said why, and it takes a kind of its own, so a read that does not go through
// puts back what the failure would have, its restore running each restore the failure handed it.
function panelRead(restores: ReadonlySet<() => void>): PanelRead {

  return {

    fail: saysNothing,
    kind: "panel",
    restore: (): void => {

      for(const restore of restores) {

        applyOutcome(restore);
      }
    },
    send: async (options) => answeredWith(await sendBodiless<ServicesPanelRead>("GET", "/config/services-panel", options), applySavedServiceOrder, saysNothing)
  };
}

/* A change on the Services tab waits for the list to stand still before it saves, so a burst of moves and ticks sends one request and shows one toast. Each change
 * restarts the one timer, a press stops it, and the hold's end starts it again, so a drag that outlasts the delay sends nothing until the row lands.
 */
function settleServiceOrder(services: readonly string[], change: OrderChange): void {

  settlingOrder ??= { changes: new Set(), services, timer: null };
  settlingOrder.changes.add(change);
  settlingOrder.services = services;
  runSettleTimer(settlingOrder);
}

// Restart the settling list's timer, held off while a row is held.
function runSettleTimer(settling: SettlingOrder): void {

  window.clearTimeout(settling.timer ?? undefined);
  settling.timer = isRowHeld ? null : window.setTimeout(sendSettlingOrder, ORDER_SETTLE_MS);
}

// Drop the settling list with its timer.
function dropSettlingOrder(): void {

  window.clearTimeout(settlingOrder?.timer ?? undefined);
  settlingOrder = null;
}

// Send the settling list, if one stands: when its timer ends, and ahead of any save that does not wait, so the list that save follows reaches the server first.
function sendSettlingOrder(): void {

  if(!settlingOrder) {

    return;
  }

  const { changes, services } = settlingOrder;

  dropSettlingOrder();
  saveServiceOrder(services, changes);
}

/* Save the service list through the save queue, because a press outrunning an answer could otherwise end the list, or the panel, on whichever request landed last.
 * A list sent while one waits replaces the waiting list in its place, so only the newest list goes next, however many saves are out ahead of it, and the kinds of
 * change it covers gather on it. A landing applies its record and its patch, and while a list waits behind it or one is settling, its changes go on to that list
 * and its toast waits, so the last landing of the run says what its strongest change asks of the user. The panel is the queue's to place, and so is a save that
 * does not go through: the list says why, and once a list is saved the queue puts back the panel last accepted, so the next change starts from that list rather
 * than carrying the one that failed, while with none saved the rows keep their arrangement for Save My Order to send again. During a hold that panel waits for the
 * hold's end, and a drop in that hold is a new change, composed from what the rows show.
 */
function saveServiceOrder(services: readonly string[], changes: Iterable<OrderChange>): void {

  const waiting = waitingListSave();

  if(waiting) {

    for(const change of changes) {

      waiting.changes.add(change);
    }

    waiting.services = services;

    return;
  }

  const entry: ListSave = {

    changes: new Set(changes),
    fail: ORDER_SAVE_FAILURE.fail,
    kind: "list",
    send: async (options) => answeredWith(await postServiceOrder(entry.services, options), (answer) => {

      landServiceOrder(entry.changes, answer);
    }, ORDER_SAVE_FAILURE.refuse),
    services
  };

  void queueSave(entry);
}

/**
 * Posts a service list to its route.
 * @param services - The list.
 * @param options - How the request goes out.
 * @returns The route's answer.
 */
export async function postServiceOrder(services: readonly string[], options: SendOptions): Promise<Answer<ServiceOrderSave>> {

  return postJson<ServiceOrderSave>("/config/service-order", { services } satisfies ServiceOrderBody, options);
}

// Apply a landed list save, its toast waiting while a list waits behind it or one is settling, which then carries its changes.
function landServiceOrder(changes: ReadonlySet<OrderChange>, answer: ServiceOrderSave & SuccessEnvelope): void {

  applySavedServiceOrder(answer);

  const carrier = waitingListSave() ?? settlingOrder;

  if(carrier) {

    for(const change of changes) {

      carrier.changes.add(change);
    }

    return;
  }

  const strongest = CHANGE_STRENGTH.find((change) => changes.has(change));

  if(strongest) {

    showToast(ORDER_SAVE_TOASTS[strongest], { type: "success" });
  }

  showPersistenceWarning(answer);
}

/**
 * Builds a control of the tab that saves as it changes: the automatic-ranking switch, each service's anchor and each service's automatic login switch. Its saves go
 * through the save queue, as the list's do, because answers landing out of order would leave a control, or the panel, on whichever landed last. A change made while
 * any save is out or waiting waits in the queue, the newest per key replacing its waiting one in its place, and a waiting change the server already holds once a
 * save of its key lands is dropped. A landing applies its record and its patch and says nothing, since the control shows its own new state, save the warning of a
 * write the file did not take, which a key's last landing alone shows, and the queue places the panel once nothing is out or waiting. A refusal or a failed
 * request says why, and the queue's rule for a save that does not go through does the rest: nothing waiting behind it goes, and after a refusal, with a list
 * saved the panel last accepted goes back, which puts the control back to what the server last answered, while with none saved the queue releases the panel and
 * runs the control's restore. A failed request reads the Services panel afresh in place of that put-back, so the control shows what the server holds, the server
 * having taken the save or not, and the put-back runs only where that read does not go through. Entries of one control are told apart from every other kind by
 * the route it posts to. The wire type a caller names is held to the landing its answer is handed, so an answer field typed apart from the landing's, markup
 * typed as a plain string among them, fails the compile where the control is built.
 * @param options - What the control gives the queue.
 * @returns The control's save.
 */
// eslint-disable-next-line @typescript-eslint/no-unnecessary-type-parameters -- The caller names the wire type its route answers with, which its landing reads.
export function createImmediateSave<Fields extends SavedOrderLanding>({ body, failure, restore, url }: ImmediateSaveOptions): ImmediateSave {

  const landSave = (key: string, value: boolean, answer: Fields & SuccessEnvelope): void => {

    const waiting = waitingControlSave(url, key);

    if(waiting?.value === value) {

      dropWaitingSave(waiting);
    }

    applySavedServiceOrder(answer);

    if(!waitingControlSave(url, key)) {

      showPersistenceWarning(answer);
    }
  };

  return {

    save: (key, value): void => {

      const waiting = waitingControlSave(url, key);

      if(waiting) {

        waiting.value = value;

        return;
      }

      const outcomes = failureOutcomes(failure(key));
      const entry: ControlSave = {

        fail: outcomes.fail,
        key,
        kind: url,
        readsPanelOnFailure: true,
        restore,
        send: async (options) => answeredWith(await postJson<Fields>(url, body(key, entry.value), options), (answer) => {

          landSave(key, entry.value, answer);
        }, outcomes.refuse),
        value
      };

      void queueSave(entry);
    }
  };
}

/**
 * Shows the warning a landed answer carries when its save leaves a channel on a service off the list, as a toast with a one-click action that adds it. Every
 * landing that may carry the warning shows it here, as showPersistenceWarning shows its own, so the channel editor and Browse Channels warn through the same toast.
 * @param answer - The landed answer.
 */
export function showServiceOrderWarning(answer: SuccessEnvelope): void {

  const warning = answer.serviceWarning;

  if(!warning) {

    return;
  }

  showToast(warning.serviceLabel + " is not on your list, so PrismCast does not use it for this channel until you add it.", { action: { label: "Add " +
    warning.serviceLabel, onclick: (): void => {

    addServiceToOrder(warning.serviceTag);
  } }, type: "warning" });
}

// Add a service to the end of the list the rows show and save it, as checking its box does, so a move still settling is not lost. The warning toast's action calls
// this. The list keeps every other service in its place, Channel Website among them.
function addServiceToOrder(tag: string): void {

  const shown = servicesPanel().list.order();

  sendSettlingOrder();

  if(!shown.includes(tag)) {

    saveServiceOrder([ ...shown, tag ], ["check"]);
  }
}

/* A reload or a closed tab takes the timer and the queue with the page, so each waiting save goes out once on a request that outlives the page, in the queue's order,
 * and leaves the queue as it goes, so a page the browser keeps to restore sends none of them again. A request the browser refuses, as one past its budget for such
 * requests, is let go, since no page is left to say so. The newest list not yet sent, a settling one ahead of a waiting one, goes in the waiting list's place, or
 * last with none waiting. A reload serves the next page before those requests leave, so that page can show the old order, and a change made there would overwrite
 * this one. The list is also left in session storage for it, which saves the list if it is recent and differs from what it shows, so its own landing places the
 * rows. A page the browser keeps to restore still holds its settling list, and a closed tab has no next page, so neither reads the entry. Each entry sent here
 * resolves its landing with no answer run, so a caller waiting on one answers again on a page the browser restores, the Setup Wizard by moving to its next step.
 */
function flushOnPagehide(event: PageTransitionEvent): void {

  const waitingList = waitingListSave();
  const services = settlingOrder?.services ?? waitingList?.services;
  const sendList = async (options: SendOptions): Promise<unknown> => services ? postServiceOrder(services, options) : undefined;
  const sent = waitingSaves;
  const posts = sent.map((entry) => (entry === waitingList) ? sendList : entry.send);

  waitingSaves = [];

  if(services && !waitingList) {

    posts.push(sendList);
  }

  for(const post of posts) {

    post({ keepalive: true }).catch(saysNothing);
  }

  for(const entry of sent) {

    resolveLanding(entry);
  }

  if(!services || event.persisted) {

    return;
  }

  const listSaves = [ outSave, waitingList ].filter((entry) => entry?.kind === "list");
  const changes = [ ...(settlingOrder?.changes ?? []), ...listSaves.flatMap((entry) => Array.from(entry.changes)) ];

  // Storage the browser refuses leaves the next page nothing to save, as a closed tab does.
  safeStorageSetJson(UNSENT_ORDER_KEY, { at: Date.now(), changes, services } satisfies UnsentOrder, SESSION_STORAGE);
}

// Save the list a page going left unsent, when it is recent and differs from the list this page shows.
function saveUnsentOrder(): void {

  // The page going writes the entry as an unsent order, and an entry that does not parse leaves the list as this page shows it, as storage the browser refuses does.
  const left = safeStorageTakeJson<Nullable<UnsentOrder>>(UNSENT_ORDER_KEY, null, SESSION_STORAGE);
  const isRecent = left && ((Date.now() - left.at) <= UNSENT_ORDER_MS);

  if(isRecent && (JSON.stringify(left.services) !== JSON.stringify(savedOrder()))) {

    saveServiceOrder(left.services, left.changes);
  }
}

/**
 * Starts the Services tab: the record of the list and the panel the served panel carries, the flush of the queue as the page goes, the save of a list a page going
 * left unsent, the list its rows make up and Save My Order.
 *
 * The list: with no list saved a change saves nothing and recounts the notice, until Save My Order is pressed. Once that save is out or waiting the answer's panel
 * is coming, and it would discard a change made meanwhile, so such a change settles behind it as any other does, while any other save out, a reset among them,
 * leaves the list unsaved. A change settling behind that first save still recounts the notice, because a save that fails leaves the rows, that change among them,
 * under the notice. A press stops a settling list's timer and the hold's end starts it again, and with nothing settling and no save out or waiting, that end places
 * the panel the hold kept waiting.
 * @param signal - The page's signal, which owns the page's pagehide listener and the list's listeners.
 */
export function startServicesTab(signal: AbortSignal): void {

  const section = pageElement("#" + panelIdOf(CHANNELS_SUBTAB_GROUP, "services") + " .section", HTMLElement);

  savedServiceOrder = readPanelOrder(section);
  acceptedServicesPanel = markupOf(section);
  window.addEventListener("pagehide", flushOnPagehide, { signal });
  saveUnsentOrder();

  const list = createServiceList(section, {

    onChange: (change, services) => {

      if(savedOrder().length === 0) {

        hasUnsavedArrangement = true;
        recountLeaveNotice(section, services);

        if(!isListSavePending()) {

          return;
        }
      }

      settleServiceOrder(services, change);
    },
    onHold: (isHeld) => {

      isRowHeld = isHeld;

      if(settlingOrder) {

        runSettleTimer(settlingOrder);

        return;
      }

      if(!isHeld && !isSavePending()) {

        releaseServicesPanel();
      }
    },
    signal
  });

  panel = { list, section };

  registerAction(ACTIONS.saveServiceOrder, () => {

    sendSettlingOrder();
    saveServiceOrder(list.order(), ["first"]);
  });
}
