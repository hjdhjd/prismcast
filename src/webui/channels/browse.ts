/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * browse.ts: The Browse Channels window: a service picked from the list's services, its channels read from the server and drawn as boxes checked, indeterminate
 * or empty, the login card of a service that needs a login, and the changes the boxes ask for applied in one request.
 */
import { ACTIONS, actionAttribute } from "../../routes/clientActions.shared.ts";
import type { AnnotatedChannel, LineupState } from "../../routes/services.shared.ts";
import { BROWSE_GUIDE_URLS_DATA, BROWSE_SERVICES_DATA } from "../../routes/config/channels/table.shared.ts";
import type { BrowseGuideUrls, BrowseService } from "../../routes/config/channels/table.shared.ts";
import { INDETERMINATE_ATTRIBUTE, generateBadge } from "../../routes/components.shared.ts";
import { LOGIN_NEEDED, LOGIN_STATUS_HEADER, serviceChannelsPath } from "../../routes/services.shared.ts";
import { attributeOf, pageElement, placeMarkup } from "../kit/dom.ts";
import { channelDisplayHtml, serviceIconHtml } from "../kit/render.ts";
import { dismissToast, showToast } from "../kit/toast.ts";
import { escapeHtml, html, joinMarkup } from "../../utils/markup.shared.ts";
import { extractErrorMessage, landedMessage, postJson, readBareAnswer, readBody, requestAnswer, showPersistenceWarning, thrownMessage } from "../kit/answers.ts";
import { offerUndo, undoMayFocus } from "../kit/undo.ts";
import { readSavedServiceOrder, showServiceOrderWarning } from "../services/saveQueue.ts";
import { BROWSE_DIALOG_IDS } from "../../routes/config/channels/menus.shared.ts";
import type { BareAnswer } from "../kit/answers.ts";
import type { BrowseLoginCardUpdate } from "../../routes/root/loginAlert.shared.ts";
import type { Markup } from "../../utils/markup.shared.ts";
import type { ModifyAction } from "../../routes/config/channels/endpoints/browse.shared.ts";
import { NO_SOURCES_LABEL } from "../../routes/config/channels/editor.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import type { WizardController } from "../kit/wizard.ts";
import { applyIndeterminate } from "../kit/controls.ts";
import { channelTable } from "../kit/channelTable.ts";
import { createWizardController } from "../kit/wizard.ts";
import { modalDialog } from "../kit/modal.ts";
import { normalizeChannelName } from "../../utils/channelName.shared.ts";
import { ownEntry } from "../../utils/plainObject.shared.ts";
import { plural } from "../../utils/words.shared.ts";
import { readPageData } from "../kit/pageData.ts";
import { registerAction } from "../kit/actionRegistry.ts";

/* The window steps from the service picker to the picked service's channels, and the channels belong to the service picked, so going back forgets the second
 * step and its marker waits for the next pick. A service the server answers as needing a login shows the login card in the list's place, recorded on the state
 * by its service, so the service's login check reaches the card only while the window shows the card or its Checking, and every other drawing of the content
 * clears it. A read's answer that lands after the user picked another service, or closed the window, is dropped.
 *
 * Each discovered channel carries the server's reading of it against the lineup, so the boxes need no matching of their own: a channel the lineup lacks is new and
 * empty, one turned off is disabled and empty, one that uses this service is current and checked, and one that uses another service, or none it can tune, is a
 * switch, drawn indeterminate. Apply sends the change each box asks for against the state it was drawn in.
 */

/**
 * What the Browse window keeps while it is open: the services it offers, the service picked and its label, the service whose login card it shows, and whether an
 * apply is out.
 */
interface BrowseState {

  // Whether an apply is out, which holds the Apply button.
  applying?: boolean;

  // The services the picker offers.
  readonly available: readonly BrowseService[];

  // The picked service's label, null until a service is picked.
  label: Nullable<string>;

  // The service whose login card the window shows, null when it shows none.
  loginCardSlug?: Nullable<string>;

  // The picked service's slug, null until a service is picked.
  slug: Nullable<string>;
}

/**
 * A box's channel state, the reading of the channel against the lineup it was drawn in.
 */
type BrowseChannelState = "current" | "disabled" | "new" | "switch";

/**
 * One change Apply sends: what to do with the channel on the browsed service, and the channel as the service names it.
 */
interface BrowseEntry {

  readonly action: ModifyAction;
  readonly canonicalKey: string;
  readonly channelSelector: string;
  readonly name: string;
  readonly serviceSlug: Nullable<string> | undefined;
  readonly stationId?: string;
  readonly url: string;
}

// The badge a free channel's row carries, the server's own badge, so it is the one every other surface draws.
const FREE_TIER_BADGE = generateBadge("Free", { variant: "flag" });

// The classes a channel's row draws its logo and name with.
const ROW_LOGO_CLASS = html("browse-channel-logo");
const ROW_TEXT_CLASS = html("browse-channel-text");

// The services Browse offers and each one's guide page, as the page's data blocks carry them, read as the window starts.
let browseServices: readonly BrowseService[] = [];
let browseGuideUrls: BrowseGuideUrls = {};

// The window's controller, once the window has started.
let browseWizard: Nullable<WizardController<BrowseState>> = null;

// The toast offering the Undo of Select All's uncheck, null with none standing. It is dismissed when the list is drawn again, when Apply is sent and when the window
// closes, because the boxes it would put back are then gone or already sent.
let selectAllUndo: Nullable<HTMLElement> = null;

/**
 * Reads the window's controller.
 * @returns The controller.
 * @throws An Error when the window has not started.
 */
function wizard(): WizardController<BrowseState> {

  if(!browseWizard) {

    throw new Error("The Browse window has not started.");
  }

  return browseWizard;
}

/**
 * Reads the service the open window has picked.
 * @returns The picked service's slug and label.
 * @throws An Error when the window has picked no service.
 */
function pickedService(): { label: string; slug: string } {

  const { label, slug } = wizard().state;

  if((typeof label !== "string") || (typeof slug !== "string")) {

    throw new Error("The Browse window holds no picked service.");
  }

  return { label, slug };
}

/**
 * Reads the services the open window offers.
 * @returns The services.
 * @throws An Error when the window holds none, as when it is closed.
 */
function availableServices(): readonly BrowseService[] {

  const { available } = wizard().state;

  if(!available) {

    throw new Error("The Browse window holds no services while it is closed.");
  }

  return available;
}

/**
 * Reads the box's channel state it was drawn in.
 * @param box - The box.
 * @returns The state.
 */
function originalOf(box: Element): string {

  return attributeOf(box, "data-original");
}

/**
 * Sets one box and every box of its channel, because a channel the service lists under several selectors shows a row for each and the server applies a change to
 * the whole channel. An unchecked box draws as the channel will stand: a switch goes back to indeterminate, a current channel shows indeterminate when it stays
 * on another service and empty when the change deletes it, and a new or disabled one stays empty.
 * @param box - The box.
 * @param checked - Whether the channel is checked.
 */
function setBrowseChannel(box: HTMLInputElement, checked: boolean): void {

  const canonical = box.getAttribute("data-canonical");
  const boxes = canonical ?
    Array.from(document.querySelectorAll<HTMLInputElement>(".browse-channel-cb")).filter((each) => each.getAttribute("data-canonical") === canonical) : [box];

  for(const each of boxes) {

    const original = originalOf(each);

    each.checked = checked;
    each.indeterminate = !checked && ((original === "switch") || ((original === "current") && (each.getAttribute("data-has-alternatives") === "true")));
  }
}

/**
 * Keeps the first box of each channel, because a change belongs to the channel, whose rows share it and setBrowseChannel keeps in step, so the first box in the
 * document stands for its channel.
 * @param boxes - The boxes, in document order.
 * @returns One box for each channel.
 */
function onePerChannel(boxes: readonly HTMLInputElement[]): HTMLInputElement[] {

  const seen = new Set<string>();

  return boxes.filter((box) => {

    const canonical = box.getAttribute("data-canonical");

    if(!canonical) {

      return true;
    }

    if(seen.has(canonical)) {

      return false;
    }

    seen.add(canonical);

    return true;
  });
}

/**
 * Reads one box for each channel among every row, hidden or showing, which Apply sends and its count reads, so what a person ticked is what Apply sends whatever the
 * filter shows.
 * @returns The boxes.
 */
function browseChannels(): HTMLInputElement[] {

  return onePerChannel(Array.from(document.querySelectorAll<HTMLInputElement>(".browse-channel-cb")));
}

/**
 * Reads one box for each channel among the rows the filter leaves showing, which Select All alone reads, for the rows it sets and for its own box's state.
 * @returns The boxes.
 */
function shownBrowseChannels(): HTMLInputElement[] {

  const boxes = Array.from(document.querySelectorAll<HTMLInputElement>(".browse-channel-cb"));

  return onePerChannel(boxes.filter((box) => box.closest<HTMLElement>(".browse-channel-item")?.hidden !== true));
}

/**
 * Writes the Apply button's count of the changes every box asks for, a box the filter hides among them since Apply sends it, each kind named, and Select All as the
 * rows showing stand. Each box's change is read through changeOf, the one reading of what Apply sends, so the count names what the press sends: an add and an
 * enable count as adds, a switch as a turn on and a remove as a turn off. An apply that is out holds the button, because a box or the filter refreshing the count
 * would otherwise wake it and let the same changes go twice.
 */
function updateBrowseCount(): void {

  if(wizard().state.applying) {

    return;
  }

  const changes: Record<ModifyAction, number> = { add: 0, enable: 0, remove: 0, switch: 0 };

  for(const box of browseChannels()) {

    const change = changeOf(box);

    if(change) {

      changes[change]++;
    }
  }

  const addCount = changes.add + changes.enable;
  const turnOnCount = changes.switch;
  const turnOffCount = changes.remove;
  const button = pageElement("#" + BROWSE_DIALOG_IDS.apply, HTMLButtonElement);
  const total = addCount + turnOnCount + turnOffCount;
  const parts: string[] = [];

  if(addCount > 0) {

    parts.push("add " + String(addCount));
  }

  if(turnOnCount > 0) {

    parts.push("turn on " + String(turnOnCount));
  }

  if(turnOffCount > 0) {

    parts.push("turn off " + String(turnOffCount));
  }

  button.textContent = (total > 0) ? "Apply (" + parts.join(", ") + ")" : "Apply";
  button.disabled = total === 0;

  const selectAll = document.getElementById("browse-select-all-cb");

  if(selectAll instanceof HTMLInputElement) {

    const shown = shownBrowseChannels();

    selectAll.checked = (shown.length > 0) && shown.every((box) => box.checked);
  }
}

// Dismisses the toast offering the Undo of Select All's uncheck, when one stands.
function dismissSelectAllUndo(): void {

  if(selectAllUndo) {

    dismissToast(selectAllUndo);
    selectAllUndo = null;
  }
}

/**
 * Sets every channel showing. An uncheck that turns this service off for a channel says so in a toast offering Undo, since one press reaches every row and a list
 * scrolled past shows no sign of it. The page keeps every box as it stood, so the Undo draws each back, the count following, and nothing is sent until Apply.
 * @param checked - Whether the channels are checked.
 */
function toggleBrowseSelectAll(checked: boolean): void {

  const shown = shownBrowseChannels();
  const turningOff = checked ? 0 : shown.filter((box) => (originalOf(box) === "current") && box.checked).length;
  const kept = Array.from(document.querySelectorAll<HTMLInputElement>(".browse-channel-cb"), (box) => ({ box, checked: box.checked,
    indeterminate: box.indeterminate }));
  const focus = undoMayFocus((element) => element.id === "browse-select-all-cb");

  for(const box of shown) {

    setBrowseChannel(box, checked);
  }

  updateBrowseCount();

  if(turningOff === 0) {

    return;
  }

  dismissSelectAllUndo();
  selectAllUndo = offerUndo("This service turns off for " + plural(turningOff, "channel") + " when you apply.", { focus, restore: (): void => {

    for(const { box, checked: wasChecked, indeterminate } of kept) {

      box.checked = wasChecked;
      box.indeterminate = indeterminate;
    }

    selectAllUndo = null;
    updateBrowseCount();
  }, type: "info" });
}

/**
 * Shows only the rows whose channel name holds the filter's text, compared in the form every layer compares channel names in. A hidden row's box is counted and
 * sent as a showing one is, so the filter leaves the count as it stands and refreshes Select All, which reads the rows showing.
 */
function filterBrowseChannels(): void {

  const query = normalizeChannelName(pageElement("#browse-search", HTMLInputElement).value);

  for(const row of document.querySelectorAll<HTMLElement>(".browse-channel-item")) {

    row.hidden = Boolean(query) && !attributeOf(row, "data-name").includes(query);
  }

  updateBrowseCount();
}

/**
 * Reads a discovered channel's state against the lineup it was drawn in, and the label its row shows: new with no lineup reading, disabled when turned off,
 * current when it uses the browsed service, and a switch otherwise, labeled with the service it uses or as having none it can tune.
 * @param lineup - The channel's lineup reading, absent for a channel the lineup lacks.
 * @param slug - The browsed service's slug.
 * @returns The state and its label.
 */
function channelStateOf(lineup: LineupState | undefined, slug: string): { label: string; state: BrowseChannelState } {

  if(!lineup) {

    return { label: "", state: "new" };
  }

  if(!lineup.enabled) {

    return { label: "Disabled", state: "disabled" };
  }

  if(lineup.currentTag === slug) {

    return { label: (lineup.source === "predefined") ? "Predefined" : "User channel", state: "current" };
  }

  return { label: lineup.currentService ? "via " + lineup.currentService : NO_SOURCES_LABEL, state: "switch" };
}

/**
 * Draws a discovered channel's row: its box carrying what Apply sends and the state it was drawn in, its name with its logo and affiliate, the lineup's name
 * where the lineup holds the channel, so the window names channels as the channel table does, and its state's label with its tier's badge.
 * @param channel - The channel.
 * @param slug - The browsed service's slug.
 * @returns The row's markup.
 */
function channelRowHtml(channel: AnnotatedChannel, slug: string): Markup {

  const lineup = channel.lineup;
  const { label, state } = channelStateOf(lineup, slug);
  // eslint-disable-next-line @typescript-eslint/prefer-nullish-coalescing -- An empty display name names nothing, so the discovery's name stands in as for none.
  const channelName = lineup?.displayName || channel.name;
  const markup: Markup[] = [html("<label class=\"browse-channel-item browse-state-", escapeHtml(state), "\" data-name=\"",
    escapeHtml(normalizeChannelName(channelName)), "\">")];

  markup.push(html("<input type=\"checkbox\" class=\"browse-channel-cb\""));
  markup.push(html(" data-name=\"", escapeHtml(channel.name), "\""));
  markup.push(html(" data-selector=\"", escapeHtml(channel.channelSelector), "\""));
  markup.push(html(" data-original=\"", escapeHtml(state), "\"", (state === "switch") ? html(" ", INDETERMINATE_ATTRIBUTE) : ""));

  if(lineup) {

    markup.push(html(" data-canonical=\"", escapeHtml(lineup.canonicalKey), "\" data-has-alternatives=\"", lineup.hasAlternatives ? "true" : "false", "\""));
  }

  if(channel.stationId) {

    markup.push(html(" data-station-id=\"", escapeHtml(channel.stationId), "\""));
  }

  markup.push(html((state === "current") ? " checked" : "", " ", actionAttribute("change", ACTIONS.toggleBrowseChannel), ">"));
  markup.push(html("<span class=\"browse-channel-name\">"));
  markup.push(channelDisplayHtml({ logoClass: ROW_LOGO_CLASS, logoUrl: lineup?.logoUrl ?? "", mode: "both", name: channelName, textClass: ROW_TEXT_CLASS }));

  if(channel.affiliate) {

    markup.push(html(" <span class=\"browse-affiliate\">(", escapeHtml(channel.affiliate), ")</span>"));
  }

  markup.push(html("</span>"));
  markup.push(html("<span class=\"browse-channel-meta\">"));

  if(label) {

    markup.push(html("<span class=\"browse-state-label\">", escapeHtml(label), "</span>"));
  }

  if(channel.tier === "free") {

    markup.push(FREE_TIER_BADGE);
  }

  return html(joinMarkup(markup), "</span></label>");
}

/**
 * Draws the picked service's channels in the window, with the hint, Select All, the filter and the legend, each box carrying its action, and the Apply button
 * shown with its count. An empty answer says to log in to the service. The list takes any login card's place, so the card's service is cleared first, and it
 * draws once the read answers, outside the controller's render, so it places the focus the picked card or Check again took with it.
 * @param channels - The service's channels.
 * @param label - The service's label.
 * @param slug - The service's slug.
 */
function renderBrowseChannelList(channels: readonly AnnotatedChannel[], label: string, slug: string): void {

  dismissSelectAllUndo();

  const controller = wizard();
  const content = pageElement("#" + BROWSE_DIALOG_IDS.content, HTMLElement);
  const modal = pageElement("#" + BROWSE_DIALOG_IDS.dialog, HTMLElement);

  controller.state.loginCardSlug = null;

  if(channels.length === 0) {

    placeMarkup(content, html("<div class=\"wizard-empty\"><div class=\"wizard-empty-title\">No channels found.</div>Make sure you are logged in to ",
      escapeHtml(label), " in Chrome.</div>"));
    modalDialog.focusContent(modal);

    return;
  }

  placeMarkup(content, html("<p class=\"wizard-hint\">Check to add this service as a source. Uncheck to turn that source off. Changes take effect when you click ",
    "Apply.</p><div class=\"browse-toolbar\"><label class=\"browse-select-all\"><input type=\"checkbox\" id=\"browse-select-all-cb\" ",
    actionAttribute("change", ACTIONS.toggleBrowseSelectAll), ">Select All</label>",
    "<input type=\"text\" class=\"form-input browse-search\" id=\"browse-search\" placeholder=\"Filter channels...\"></div>",
    "<div class=\"browse-legend\"><span class=\"browse-legend-item\"><input type=\"checkbox\" disabled> New channel</span>",
    "<span class=\"browse-legend-item\"><input type=\"checkbox\" ", INDETERMINATE_ATTRIBUTE, " disabled> On another service</span>",
    "<span class=\"browse-legend-item\"><input type=\"checkbox\" checked disabled> Uses this service</span></div>",
    "<div class=\"browse-channel-list\" id=\"browse-channel-list\">", joinMarkup(channels.map((channel) => channelRowHtml(channel, slug))), "</div>"));

  controller.setTitle(html("Browse Channels <span class=\"browse-header-count\">(", escapeHtml(label), " \u2014 ", channels.length, " channels)</span>"));

  // A box's indeterminate state is a property alone, which no attribute sets, so each switch's box and the legend's carry the mark and take the state once they
  // stand in the page.
  applyIndeterminate(content);

  // The filter's input, an event the dispatcher does not carry, lives and ends with the list, which the next drawing of the content replaces.
  pageElement("#browse-search", HTMLInputElement).addEventListener("input", filterBrowseChannels);

  controller.show(BROWSE_DIALOG_IDS.apply);
  updateBrowseCount();
  modalDialog.focusContent(modal);
}

/**
 * Draws the login card of a service the server answered as needing a login: Log in carries the login alert's own action and the service's slug, so the dispatcher
 * opens the same login window the alert does, and Check again reads the guide anyway. The card's service is recorded on the state, which the close clears. The
 * card draws outside the controller's render, so it places a lost focus itself, which leaves alone a login box served above the window.
 * @param slug - The service's slug.
 * @param label - The service's label.
 */
function renderBrowseLoginNeeded(slug: string, label: string): void {

  wizard().state.loginCardSlug = slug;
  placeMarkup(pageElement("#" + BROWSE_DIALOG_IDS.content, HTMLElement), html("<div class=\"wizard-empty\"><div class=\"wizard-empty-title\">", escapeHtml(label),
    " needs a login.</div><div class=\"wizard-step-centered-compact\"><button type=\"button\" class=\"btn btn-primary\" ",
    actionAttribute("click", ACTIONS.startServiceLogin), " data-service=\"", escapeHtml(slug), "\">Log in</button> <button type=\"button\" class=\"btn btn-secondary\" ",
    actionAttribute("click", ACTIONS.checkBrowseAgain), ">Check again</button></div></div>"));
  modalDialog.focusContent(pageElement("#" + BROWSE_DIALOG_IDS.dialog, HTMLElement));
}

/**
 * Draws why a service's channels did not load, in the list's place, while the window still shows the service the read was for. The error replaces any login card,
 * so it clears the card's service.
 * @param slug - The service's slug the read was for.
 * @param sentence - Why the channels did not load.
 */
function renderBrowseFailure(slug: string, sentence: string): void {

  if(wizard().state.slug !== slug) {

    return;
  }

  wizard().state.loginCardSlug = null;
  placeMarkup(pageElement("#" + BROWSE_DIALOG_IDS.content, HTMLElement), html("<div class=\"wizard-empty\"><div class=\"wizard-empty-title\">",
    "Could not discover channels.</div>", escapeHtml(sentence), "</div>"));
}

/**
 * Reads a service's channels into the second step, under a spinner. A refresh reads the guide whatever the server holds, which is how Check again reads a service
 * the server answered as needing a login. An answer that lands after the user picked another service, or closed the window, is dropped; an empty answer carrying
 * the login header draws the login card, and every other answer draws the list. The spinner and the error each replace any login card, so each clears the card's
 * service, and a login check that answers while the read runs leaves the view to the read. Only the request and the read of its answer are tried, so a throw
 * drawing the card or the list reaches the console as itself rather than as a read that failed.
 * @param slug - The service's slug.
 * @param label - The service's label.
 * @param refresh - Whether the read asks the server to read the guide again.
 */
async function loadBrowseChannels(slug: string, label: string, refresh: boolean): Promise<void> {

  wizard().state.loginCardSlug = null;
  placeMarkup(pageElement("#" + BROWSE_DIALOG_IDS.content, HTMLElement), html("<div class=\"wizard-spinner\">Discovering channels from ", escapeHtml(label),
    "...</div>"));

  // The channels with whether the answer marks the service as needing a login, or the refusal the route answers in their place.
  let read: BareAnswer<{ readonly channels: readonly AnnotatedChannel[]; readonly loginNeeded: boolean }>;

  try {

    read = await readBareAnswer(await fetch(serviceChannelsPath(slug, { lineup: true, refresh })), async (response) => ({

      channels: await readBody<readonly AnnotatedChannel[]>(response),
      loginNeeded: response.headers.get(LOGIN_STATUS_HEADER) === LOGIN_NEEDED
    }));
  } catch(error) {

    // eslint-disable-next-line no-console -- The window says the read failed, so the console alone carries the whole error.
    console.error("Channel discovery request failed.", error);
    renderBrowseFailure(slug, thrownMessage(error, "") || ("Check that Chrome is running and you are logged in to " + label + "."));

    return;
  }

  if("refusal" in read) {

    renderBrowseFailure(slug, extractErrorMessage(read.refusal, "Discovery failed."));

    return;
  }

  if(wizard().state.slug !== slug) {

    return;
  }

  const { channels, loginNeeded } = read.body;

  if(loginNeeded && (channels.length === 0)) {

    renderBrowseLoginNeeded(slug, label);

    return;
  }

  renderBrowseChannelList(channels, label, slug);
}

/**
 * Follows the login check of the service whose login card the window shows, rather than the login box closing: every way a login ends runs that check, and its
 * verdict is the one answer to whether the login worked. The status display hands the card each of the check's views, and word that a check whose Checking the
 * page held ended while the page was away. An update for another service, or one that lands while the window shows neither the card nor its Checking, changes
 * nothing. Checking replaces the card with the check's own text, a verdict other than confirmed puts the card back, and a confirmed login or an ended check reads
 * the channels, so the server's answer, the list or the card, decides what the window shows. The read asks without a refresh: the server normally answers from
 * the read the check just made, and reads the guide again only when the provider did not keep that read as a complete lineup, or the browser relaunched between
 * the check and the read.
 * @param update - The check's view, or word that the check ended.
 */
export function updateBrowseLoginCard(update: BrowseLoginCardUpdate): void {

  if(update.service !== wizard().state.loginCardSlug) {

    return;
  }

  switch(update.state) {

    case "checking": {

      placeMarkup(pageElement("#" + BROWSE_DIALOG_IDS.content, HTMLElement), html("<div class=\"wizard-spinner\">", escapeHtml(update.message), "</div>"));

      break;
    }

    case "confirmed":
    case "ended": {

      void loadBrowseChannels(update.service, pickedService().label, false);

      break;
    }

    default: {

      renderBrowseLoginNeeded(update.service, pickedService().label);
    }
  }
}

/**
 * Draws a step of the window. The first draws the service picker, each service a button whose press picks it, and clears the picked service and the login card's,
 * so a step indicator never jumps to the second step with a stale service and no login check draws over the grid. The second reads the picked service's channels.
 * @param step - The step.
 */
function renderBrowseStep(step: number): void {

  const controller = wizard();
  const available = availableServices();

  if((step > 1) && (available.length > 1)) {

    controller.show(BROWSE_DIALOG_IDS.back);
  } else {

    controller.hide(BROWSE_DIALOG_IDS.back);
  }

  controller.setTitle(html("Browse Channels"));
  controller.hide(BROWSE_DIALOG_IDS.apply);

  if(step !== 1) {

    const { label, slug } = pickedService();

    void loadBrowseChannels(slug, label, false);

    return;
  }

  const content = pageElement("#" + BROWSE_DIALOG_IDS.content, HTMLElement);

  controller.state.slug = null;
  controller.state.label = null;
  controller.state.loginCardSlug = null;
  // Each card is a button carrying its pick's action, so a key picks it as a press does.
  placeMarkup(content, html("<p class=\"wizard-hint\">Select a service to see its available channels.</p><div class=\"wizard-provider-grid\">",
    joinMarkup(available.map((service) => html("<button type=\"button\" class=\"wizard-provider-card\" data-slug=\"", escapeHtml(service.slug), "\" data-label=\"",
      escapeHtml(service.label), "\" ", actionAttribute("click", ACTIONS.pickBrowseService), ">", serviceIconHtml({ domain: service.domain,
        iconUrl: service.iconUrl ?? "", mode: "both", name: service.label }), "</button>"))),
    "</div>"));
}

/**
 * Picks the service a card names and moves the window to its channels.
 * @param card - The card.
 */
function pickBrowseService(card: HTMLElement): void {

  const controller = wizard();

  controller.state.slug = attributeOf(card, "data-slug");
  controller.state.label = attributeOf(card, "data-label");
  void controller.next();
}

/**
 * Opens the window over the services the saved list names, or every service Browse offers when the list names none of them. With one service to offer, the window
 * opens on its channels, the last step the server rendered, the picker skipped.
 * @param opener - The control the window's close gives the focus back to.
 */
export function openBrowseModal(opener?: HTMLElement): void {

  const controller = wizard();
  const savedOrder = readSavedServiceOrder();
  const listed = browseServices.filter((service) => savedOrder.includes(service.slug));
  const available = (listed.length === 0) ? browseServices : listed;
  const [only] = available;

  if(only && (available.length === 1)) {

    const last = controller.getStepCount();

    controller.state = { available, label: only.label, slug: only.slug };
    controller.open({ highestStep: last, opener, step: last });

    return;
  }

  controller.state = { available, label: null, slug: null };
  controller.open({ opener });
}

/**
 * Reads the change a box asks for against the state it was drawn in: a new channel checked is added, a disabled one checked is turned on, a switch checked moves to
 * this service, and a current one unchecked turns this service off.
 * @param box - The box.
 * @returns The change, or null when the box asks for none.
 */
function changeOf(box: HTMLInputElement): Nullable<BrowseEntry["action"]> {

  switch(originalOf(box)) {

    case "current": {

      return box.checked ? null : "remove";
    }

    case "disabled": {

      return box.checked ? "enable" : null;
    }

    case "new": {

      return box.checked ? "add" : null;
    }

    case "switch": {

      return (box.checked && !box.indeterminate) ? "switch" : null;
    }

    default: {

      return null;
    }
  }
}

/**
 * Reads the sentence the window's X and Escape ask Discard Changes? with while a box asks for a change Apply has not sent, the filter's hidden rows among them,
 * since Apply sends them too, or null while none does.
 * @returns The sentence, or null.
 */
function unappliedSentence(): Nullable<string> {

  if(!Array.from(document.querySelectorAll<HTMLInputElement>(".browse-channel-cb")).some((box) => changeOf(box) !== null)) {

    return null;
  }

  return "Your changes to " + pickedService().label + "'s channels have not been applied.";
}

/**
 * Applies the change each channel's box asks for, a box the filter hides among them, since what a person ticked is what Apply sends whatever the filter shows. The
 * button holds while the request is out, and a request that does not go through gives it back with its count.
 */
export async function submitBrowseChannels(): Promise<void> {

  const controller = wizard();
  const slug = controller.state.slug;
  const guideUrl = ((typeof slug === "string") ? ownEntry(browseGuideUrls, slug) : undefined) ?? "";
  const entries: BrowseEntry[] = [];

  for(const box of browseChannels()) {

    const action = changeOf(box);

    if(!action) {

      continue;
    }

    const stationId = box.getAttribute("data-station-id");

    entries.push({

      action,
      canonicalKey: box.getAttribute("data-canonical") ?? "",
      channelSelector: attributeOf(box, "data-selector"),
      name: attributeOf(box, "data-name"),
      serviceSlug: slug,
      url: guideUrl,
      ...(stationId ? { stationId } : {})
    });
  }

  if(entries.length === 0) {

    return;
  }

  const button = pageElement("#" + BROWSE_DIALOG_IDS.apply, HTMLButtonElement);

  dismissSelectAllUndo();
  button.disabled = true;
  button.textContent = "Applying...";
  controller.state.applying = true;

  const giveBack = (): void => {

    wizard().state.applying = false;
    updateBrowseCount();
  };

  const answer = await requestAnswer(async () => postJson("/config/channels/modify", { channels: entries }), { failure: "Failed to apply the changes" });

  if(!answer) {

    giveBack();

    return;
  }

  wizard().close();
  showToast(landedMessage(answer, "Channels updated."), { type: "success" });

  if(answer.patch) {

    channelTable.applyPatch(answer.patch);
  }

  showServiceOrderWarning(answer);
  showPersistenceWarning(answer);
}

/**
 * Starts the Browse window: the services and guide pages its data blocks carry, its controller over its modal, and the actions of Browse Channels, a service's
 * card, Check again, Select All, a channel's box and Apply.
 * @param signal - The page's signal, which owns the window's Back, Next and close listeners.
 */
export function startBrowse(signal: AbortSignal): void {

  browseServices = readPageData(BROWSE_SERVICES_DATA);
  browseGuideUrls = readPageData(BROWSE_GUIDE_URLS_DATA);

  // The window has no error display, so a press of Next with no service picked stays on the picker.
  browseWizard = createWizardController<BrowseState>({

    forgetsOnBack: true,
    modalId: BROWSE_DIALOG_IDS.dialog,
    onClose: dismissSelectAllUndo,
    onRender: renderBrowseStep,
    onValidate: (step) => ((step === 1) && !wizard().state.slug) ? "Select a service." : "",
    signal,
    titleId: BROWSE_DIALOG_IDS.title,
    unsavedSentence: unappliedSentence
  });

  registerAction(ACTIONS.checkBrowseAgain, () => {

    const { label, slug } = pickedService();

    void loadBrowseChannels(slug, label, true);
  });

  registerAction(ACTIONS.openBrowseModal, (target) => {

    openBrowseModal(target);
  });

  registerAction(ACTIONS.pickBrowseService, (target) => {

    pickBrowseService(target);
  });

  registerAction(ACTIONS.submitBrowseChannels, () => {

    void submitBrowseChannels();
  });

  registerAction(ACTIONS.toggleBrowseChannel, (target) => {

    if(target instanceof HTMLInputElement) {

      setBrowseChannel(target, target.checked);
      updateBrowseCount();
    }
  });

  registerAction(ACTIONS.toggleBrowseSelectAll, (target) => {

    if(target instanceof HTMLInputElement) {

      toggleBrowseSelectAll(target.checked);
    }
  });
}
