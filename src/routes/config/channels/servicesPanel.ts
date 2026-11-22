/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * servicesPanel.ts: The server's render of the ranked service list and of the Services tab that holds it.
 *
 * The server composes every row, and the page moves the row nodes and replaces them from a save's answer, so one control serves each surface that ranks services with no
 * client markup: one row per service, in the ranked list or in Other Services, where a stylesheet rule hides what only a ranked row shows. On the Services tab a row also
 * carries its service's anchor and, for a service PrismCast can sign in on its own, its automatic login switch with the note saying what that switch lets PrismCast
 * do, each out of sight in Other Services so a service unchecked keeps them for its return. The login panel a channel's row opens lives here as well, because it
 * reads each source's login as the list reads each service's, and so does the link above the channel table, which draws the list's icons.
 */
import { CHANNEL_WEBSITE_TAG, countOwnOrders, getAllServiceTags, getChannelServiceTags, getEffectiveOrder, getResolvedChannel, getServiceMeta, getServiceOrder,
  getSourceLabel, getSourceSignInSubject, getTuneWalk, isAutomaticLoginSwitchOn, isChannelWebsite, isServiceAnchored, isUntrackedSource, linksThroughTvProvider,
  listChannelSources, offersAutomaticLogin, readTuneCut, resolveSignInSubject, resolveSourceIcon } from "../../../config/services.ts";
import type { ChannelListingEntry, Nullable, SignInSteps, SignInSubject } from "../../../types/index.ts";
import { LOGIN_STATE_WORDS, generateAnchorToggle, generateRowGrip, generateWizardModal, loginStateClass, serviceDisplaySpan } from "../../components.ts";
import { escapeHtml, serializeAttrs } from "../../../utils/index.ts";
import { getChannelListing, isVisibleChannel } from "../../../config/userChannels.ts";
import { ACTIONS } from "../../clientActions.ts";
import { CONFIG } from "../../../config/index.ts";
import { ICON_GLOBE } from "../../icons.ts";
import type { LoginStatus } from "../../components.ts";
import type { SourceEntry } from "../../../config/services.ts";
import { getSignIn } from "../../../providers/index.ts";
import { getSignInState } from "../../../config/health.ts";
import { ownOrderLabel } from "../../root/scripts/ownOrderLabel.ts";
import { renderServiceLoginButton } from "../../root/loginAlert.ts";

// The examples the side column shows.
const EXAMPLE_COUNT = 3;

// How many of the listed services' icons the link above the channel table shows.
const LINK_ICON_COUNT = 6;

// What the list says about a channel website, the one row whose box stays checked.
const DIRECT_NOTE = "Each channel's own website. Always included, and it can sit anywhere in the list.";

// What the list says it starts from, on each surface that offers it with no list saved.
const NOT_CHOSEN_LIST_NOTE = "This list starts with Channel Website and the services you have logged in to.";

// The button that saves the first list, on each surface that saves on a button.
const SAVE_FIRST_LIST_LABEL = "Save My Order";

// What the automatic-ranking card says of its switch and of the anchor each listed service carries, and what it says in its place while no list is saved, when the
// switch is disabled because no channel has a walk of more than one source to rank.
const RANKING_HINT = "PrismCast orders each channel's sources by how reliably they have played, then by picture quality, and uses your order where they tie. A " +
  "channel can turn this on or off for itself in its editor. Anchor a service to keep it where this list puts it on every channel.";
const RANKING_NEEDS_LIST_HINT = "Save your order to use automatic ranking.";

// The labels of the automatic login switch: a service's that logs back in with the password Chrome saved, and Channel Website's and a TV Everywhere service's, which
// sign in through a TV provider. linksThroughTvProvider places each, through automaticLoginLabel.
const AUTOMATIC_LOGIN_LABEL = "Automatic login";
const TV_EVERYWHERE_LOGIN_LABEL = "Automatic TV Everywhere login";

// The name a screen reader gives a switch: its label and the service's name.
const switchName = (label: string, name: string): string => label + " for " + name;

// What the button on a switch's line reads, which opens the switch's full note in its short line's place and closes it again.
const HOW_IT_WORKS_LABEL = "How it works";

// The note beside a switch that logs back in with the password Chrome saved: what the route does, then the terms box every such login page may show.
const routeNote = (name: string): string => "When " + name + " logs you out, PrismCast logs back in with the password Chrome saved.";
const TERMS_BOX_NOTE = "If the login page shows a box for agreeing to its terms, PrismCast ticks it.";

// What each step a sign-in record declares adds to its note, a step whose entry is null adding no sentence. The notes stay short, so a popup's close and a choice of
// the password beside other ways in, which automatic login still takes, go unsaid, and the type asks for an entry for every step kind, so a kind added later is
// decided here.
const STEP_NOTES: Readonly<Record<keyof SignInSteps, Nullable<(name: string) => string>>> = {

  agree: (name) => "If " + name + " asks you to agree to its terms before you log in, PrismCast agrees.",
  choice: null,
  close: null,
  remember: () => "It also ticks the box that keeps you signed in."
};

// Who asks a sign-in of Channel Website's switch, which its note and its short line each name.
const CHANNEL_WEBSITE_ASKER = "a channel website";

// The short line under a switch that signs in through a TV provider, naming who asks.
const tvProviderLine = (asker: string): string => "When " + asker + " asks you to sign in with your TV provider, PrismCast does it for you.";

// The note beside a switch that signs in through a TV provider, naming who asks and the site that shows a terms prompt, and the sentences Channel Website's note
// adds on how PrismCast finds a channel website's lapsed link: its daily check while nothing plays, and on a site that check cannot read, the tune that reaches it.
const tvProviderNote = (asker: string, site: string): string => "When " + asker + " asks you to sign in with your TV provider, whether for the first time or " +
  "after its link lapses, PrismCast does it for you through a service you are logged in to. It uses no password, and the only thing it types is your TV " +
  "provider's name. If " + site + " shows a terms prompt, PrismCast agrees to it the way you would, and with YouTube TV it chooses your Google account when " +
  "Google shows only one and continues past Google's request to share it with " + site + ".";
const CHANNEL_WEBSITE_LAPSE_NOTE = "PrismCast checks about once a day while nothing is playing. On sites it cannot check, it finds out only when a tune reaches " +
  "the site, so that tune uses another source or fails, and PrismCast then tries to sign you in for the next one.";

// The line under the switch of a sign-in record whose automatic login asks Chrome for its saved login, the same under each.
const SAVED_LOGIN_RISK_NOTE = "While this is on, any page of a site whose login Chrome saved can ask Chrome for that login without a prompt. It may not start " +
  "working until Chrome's next quiet restart.";

/**
 * Reads the label of a service's automatic login switch, in the form linksThroughTvProvider gives it, which the switch, its accessible name and the switch's route
 * read.
 * @param tag - The service tag: direct for Channel Website, or a sign-in record's id.
 * @returns The label.
 */
export function automaticLoginLabel(tag: string): string {

  return linksThroughTvProvider(tag) ? TV_EVERYWHERE_LOGIN_LABEL : AUTOMATIC_LOGIN_LABEL;
}

/**
 * Composes the note beside a service's automatic login switch: Channel Website's from the TV provider note and the sentences on how PrismCast finds a site's
 * lapsed link, a TV Everywhere service's from the TV provider note under its own name, and a service that logs back in with the password Chrome saved from the
 * route's note, the terms box's and the sentence of each step its sign-in record declares, in STEP_NOTES' order.
 * @param tag - The service tag: direct for Channel Website, or a sign-in record's id.
 * @param name - The service's name, as its row shows it.
 * @returns The note.
 */
function automaticLoginNote(tag: string, name: string): string {

  if(tag === CHANNEL_WEBSITE_TAG) {

    return tvProviderNote(CHANNEL_WEBSITE_ASKER, "the site") + " " + CHANNEL_WEBSITE_LAPSE_NOTE;
  }

  if(linksThroughTvProvider(tag)) {

    return tvProviderNote(name, name);
  }

  const steps = getSignIn(tag)?.steps ?? {};
  const stepNotes = (Object.keys(STEP_NOTES) as (keyof SignInSteps)[]).flatMap((step) => {

    const note = STEP_NOTES[step];

    return ((steps[step] !== undefined) && note) ? [note(name)] : [];
  });

  return [ routeNote(name), TERMS_BOX_NOTE, ...stepNotes ].join(" ");
}

/**
 * Composes the short line under a service's automatic login switch, by the split automaticLoginNote makes: Channel Website's and a TV Everywhere service's from the
 * TV provider line naming who asks, and a service that logs back in with the password Chrome saved from the route's sentence that opens its note.
 * @param tag - The service tag: direct for Channel Website, or a sign-in record's id.
 * @param name - The service's name, as its row shows it.
 * @returns The short line.
 */
function automaticLoginSummary(tag: string, name: string): string {

  if(tag === CHANNEL_WEBSITE_TAG) {

    return tvProviderLine(CHANNEL_WEBSITE_ASKER);
  }

  if(linksThroughTvProvider(tag)) {

    return tvProviderLine(name);
  }

  return routeNote(name);
}

/**
 * Renders a service's automatic login switch on a line with its How it works button, the short line under it, the full note the button opens in the short line's
 * place, and the risk line under a switch whose sign-in record asks Chrome for its saved login, outside the short line and the note. The switch names the short
 * line and the risk line as its description, so a screen reader reads the words beside it with it, and never the full note, which it would read whole at each
 * focus. The button carries no id, so a placed panel gives the focus back to it by its data-service-control value, as it does the row's other controls.
 * @param options - The switch's options.
 * @param options.idPrefix - What the row's box's id starts with, which the short line's, the full note's and the risk line's ids start with as well.
 * @param options.isOn - Whether the service's automatic login is on.
 * @param options.name - The service's name, as its row shows it.
 * @param options.tag - The service tag.
 * @returns The switch's HTML.
 */
function renderAutomaticLoginSwitch({ idPrefix, isOn, name, tag }: { idPrefix: string; isOn: boolean; name: string; tag: string }): string {

  const label = automaticLoginLabel(tag);
  const accessibleName = switchName(label, name);
  const noteId = idPrefix + "-" + tag + "-login-note";
  const detailsId = idPrefix + "-" + tag + "-login-details";
  const riskId = idPrefix + "-" + tag + "-login-risk";
  const asksChrome = getSignIn(tag)?.route === "askChrome";

  return "<div class=\"service-login\"><div class=\"service-login-switch\"><label class=\"export-option-label\"><input" +
    serializeAttrs({ "aria-describedby": asksChrome ? (noteId + " " + riskId) : noteId, "aria-label": accessibleName, checked: isOn, "class": "form-checkbox",
      "data-change-action": ACTIONS.saveAutomaticLogin, "data-label": label, "data-service-control": "login", type: "checkbox" }) + ">" + escapeHtml(label) +
    "</label><button" + serializeAttrs({ "aria-controls": detailsId, "aria-expanded": "false", "aria-label": HOW_IT_WORKS_LABEL + ": " + accessibleName,
    "class": "btn-link", "data-click-action": ACTIONS.toggleServiceLoginNote, "data-service-control": "note", type: "button" }) + ">" + HOW_IT_WORKS_LABEL +
    "</button></div><span class=\"service-note service-login-summary\" id=\"" + escapeHtml(noteId) + "\">" + escapeHtml(automaticLoginSummary(tag, name)) +
    "</span><span class=\"service-note service-login-details\" id=\"" + escapeHtml(detailsId) + "\">" + escapeHtml(automaticLoginNote(tag, name)) + "</span>" +
    (asksChrome ? "<span class=\"service-note\" id=\"" + escapeHtml(riskId) + "\">" + escapeHtml(SAVED_LOGIN_RISK_NOTE) + "</span>" : "") + "</div>";
}

/**
 * The channels holding one set of service tags: the visible ones for the leave notice, which recounts from them as boxes change, and the enabled ones for each row's
 * channel count.
 */
export interface ChannelTagSet {

  // How many of those channels hold this set.
  readonly count: number;

  // The tags the service list ranks those channels' sources under, each source not switched off counting.
  readonly tags: readonly string[];
}

/**
 * Reads the channels a caller counts by the set of service tags each holds, the one pass the leave notice and each row's channel count read. The notice counts the
 * visible channels, because it says what a list takes out of the playlist. A row counts every enabled channel, because a saved list hides the channels held only by
 * services it leaves off, which are the very ones a row in Other Services is read for.
 * @param listing - The channel listing.
 * @param isCounted - Which of its channels count.
 * @returns Each set of tags with how many counted channels hold it.
 */
function readChannelTagSets(listing: readonly ChannelListingEntry[], isCounted: (entry: ChannelListingEntry) => boolean): ChannelTagSet[] {

  const sets = new Map<string, { count: number; tags: string[] }>();

  for(const entry of listing) {

    if(!isCounted(entry)) {

      continue;
    }

    const tags = getChannelServiceTags(entry.key).toSorted();
    const id = tags.join("\n");
    const set = sets.get(id);

    if(set) {

      set.count++;
    } else {

      sets.set(id, { count: 1, tags });
    }
  }

  return Array.from(sets.values());
}

/**
 * Reads the services a login has been recorded for: one whose tag is a sign-in record's id through that record's state, and any other through the state of the
 * sign-in subject the resolver answers for its row key read as an address, so a service mapped by a hostname counts once its subject, a record's or its site's,
 * holds a state. An entry reading as needing login counts, because the user has an account there all the same. Channel Website has no domain, so it never
 * answers.
 * @returns The service tags, in the order getAllServiceTags answers.
 */
function recordedLoginTags(): string[] {

  return getAllServiceTags().filter(({ domain, tag }) => {

    const signIn = getSignIn(tag);
    const subject: Nullable<SignInSubject> = signIn ? { id: signIn.id, kind: "signIn" } : (domain ? resolveSignInSubject("https://" + domain + "/") : null);

    return (subject !== null) && (getSignInState(subject) !== null);
  }).map(({ tag }) => tag);
}

/**
 * Reads the order the surfaces that rank services open on: the list the user saved, or with none saved Channel Website and the services a login has been recorded for.
 * @returns The service tags in rank order.
 */
export function offeredServiceOrder(): string[] {

  const list = getServiceOrder();

  return (list.length > 0) ? list : [ CHANNEL_WEBSITE_TAG, ...recordedLoginTags() ];
}

/**
 * Renders one service's row. The tags a list ranks can include one no store names any more, a deleted profile's among them, so the row names it by the tag itself and its
 * box still takes it off the list.
 * @param options - The row's options.
 * @param options.anchored - Whether the service is anchored, absent on a surface that offers no anchor.
 * @param options.automaticLogin - Whether the service's automatic login is on, absent on a surface that offers no switch and for a service that has none.
 * @param options.channels - How many enabled channels hold a source on the service that is not switched off.
 * @param options.idPrefix - What the box's id starts with, so a page holding several lists keeps each id unique.
 * @param options.info - What the service list knows of the service, absent for a tag it does not know.
 * @param options.login - Whether the row draws the service's login button, which only the Services tab offers.
 * @param options.rank - The row's rank, absent for a row in Other Services.
 * @param options.tag - The service tag.
 * @returns The row's HTML.
 */
function renderServiceRow({ anchored, automaticLogin, channels, idPrefix, info, login, rank, tag }: { anchored?: boolean; automaticLogin?: boolean; channels: number;
  idPrefix: string; info: ReturnType<typeof getAllServiceTags>[number] | undefined; login?: boolean; rank?: number; tag: string;
}): string {

  const channelCount = (channels === 0) ? "No channels" : String(channels) + ((channels === 1) ? " channel" : " channels");
  const name = info?.displayName ?? tag;
  const safeName = escapeHtml(name);
  const id = escapeHtml(idPrefix + "-" + tag);
  const isDirect = tag === CHANNEL_WEBSITE_TAG;
  const ranked = rank !== undefined;
  const boxState = (ranked ? " checked" : "") + (isDirect ? " disabled" : "");

  return [
    "<li class=\"service-row\" data-tag=\"" + escapeHtml(tag) + "\" data-name=\"" + safeName + "\">",

    // A row moves between the lists as one node, so a row out of the list holds its grip too, disabled, where the stylesheet hides it.
    generateRowGrip(name, !ranked),
    "<span class=\"service-rank\">" + (ranked ? String(rank) : "") + "</span>",
    "<input type=\"checkbox\" class=\"service-box\" id=\"" + id + "\" data-service-control=\"box\" data-change-action=\"" + ACTIONS.toggleServiceRow + "\"" + boxState +
      ">",
    "<label class=\"service-label\" for=\"" + id + "\">",

    // Channel Website has no domain to draw an icon from, so the row leads with the globe and the span keeps the text the icon pass reads.
    "<span class=\"service-name\">" + (isDirect ? "<span class=\"provider-generic-icon\">" + ICON_GLOBE + "</span>" : "") +
      serviceDisplaySpan(name, info?.domain, info?.iconUrl) + "</span>",
    ...(isDirect ? ["<span class=\"service-note\">" + escapeHtml(DIRECT_NOTE) + "</span>"] : []),
    "</label>",

    // How many enabled channels the service carries, whatever the saved list leaves out, so a row in Other Services says what the service holds before its box is
    // checked. A channel several services carry counts on each of them.
    "<span class=\"service-count\">" + channelCount + "</span>",

    // The login button sits ahead of the anchor, so it holds one column whether the row's anchor shows or, out of the list, the stylesheet hides it, and a row out
    // of the list keeps it, because a service can be logged in to before it is checked. Only a surface that offers logins draws it.
    ...((login === true) ? [renderServiceLoginButton(tag)] : []),

    // A row out of the list holds its anchor too, where the stylesheet hides it, so a service unchecked keeps its stored anchor for its return.
    ...((anchored === undefined) ? [] : [generateAnchorToggle({ action: ACTIONS.saveServiceAnchor, anchored, attributes: { "data-service-control": "anchor" }, name })]),

    // The switch comes last, so with the row wrapping it, its How it works button and the short line or note under them take their own lines below the row's name
    // while the row's first line keeps its controls, and the focus meets the controls in the order the eye does. A row out of the list holds its switch too, where
    // the stylesheet hides it, as it holds its anchor.
    ...((automaticLogin === undefined) ? [] : [renderAutomaticLoginSwitch({ idPrefix, isOn: automaticLogin, name, tag })]),
    "</li>"
  ].join("");
}

/**
 * Renders the ranked service list: a row per service, the listed ones in `ol.service-list-ranked` in their rank and every other service in `.service-list-other` in name
 * order. Channel Website always ranks, because a list leaving it out still tunes it, so a list that leaves it out shows it first. A surface that anchors services
 * passes how each reads, and each row then carries its anchor toggle, so a surface that only ranks the list carries none. A surface that offers the automatic login
 * switches passes how each reads, and each row of a service that has a switch then carries it. A surface that offers logins draws each row's login button.
 * @param options - The list's options.
 * @param options.idPrefix - What each box's id starts with.
 * @param options.isAnchored - Reads whether a service is anchored, absent on a surface that offers no anchor.
 * @param options.isAutomaticLoginSwitchOn - Reads whether a service's automatic login switch is saved on, the stored setting the switch draws whatever the
 *   service list holds, absent on a surface that offers no switch.
 * @param options.listing - The channel listing each row's channel count reads, which a caller already holding one passes.
 * @param options.offersLogin - Whether each row draws its login button, the Services tab's alone.
 * @param options.order - The service tags to rank.
 * @returns The list's HTML.
 */
export function generateServiceList({ idPrefix, isAnchored, isAutomaticLoginSwitchOn, listing = getChannelListing(), offersLogin = false, order }: {
  readonly idPrefix: string; readonly isAnchored?: (tag: string) => boolean; readonly isAutomaticLoginSwitchOn?: (tag: string) => boolean;
  readonly listing?: readonly ChannelListingEntry[]; readonly offersLogin?: boolean; readonly order: readonly string[];
}): string {

  const channels = new Map<string, number>();

  for(const { count, tags } of readChannelTagSets(listing, ({ enabled }) => enabled)) {

    for(const tag of tags) {

      channels.set(tag, (channels.get(tag) ?? 0) + count);
    }
  }

  const infoByTag = getServiceMeta();
  const ranked = order.includes(CHANNEL_WEBSITE_TAG) ? order : [ CHANNEL_WEBSITE_TAG, ...order ];
  const row = (tag: string, rank?: number): string => renderServiceRow({ anchored: isAnchored?.(tag),
    automaticLogin: offersAutomaticLogin(tag) ? isAutomaticLoginSwitchOn?.(tag) : undefined, channels: channels.get(tag) ?? 0, idPrefix, info: infoByTag.get(tag),
    login: offersLogin, rank, tag });
  const rows = ranked.map((tag, index) => row(tag, index + 1));
  const others = Array.from(infoByTag.values()).filter(({ tag }) => !ranked.includes(tag)).map(({ tag }) => row(tag));

  return [
    "<ol class=\"service-list-ranked\">" + rows.join("") + "</ol>",
    "<div class=\"service-list-other-section\">",
    "<h3>Other Services</h3>",
    "<p class=\"service-list-hint\">Check a service you have to add it to the bottom of your list. Channels only on unchecked services are left out of your playlist " +
      "and lineup.</p>",
    "<ul class=\"service-list-other\">" + others.join("") + "</ul>",
    "</div>",
    "<div class=\"service-list-status\" role=\"status\"></div>"
  ].join("\n");
}

/**
 * Reads what a list would leave out as the leave notice says it: the visible channels whose every source sits on a service the list does not hold, in the sentence the
 * list's state asks for. The body is deliberately self-contained, literals and no module-scope helpers, because it is emitted to the browser via
 * Function.prototype.toString() so the page's recount as boxes change reads as this render does.
 * @param options - The notice's options.
 * @param options.chosen - Whether the user has a list saved.
 * @param options.services - The service tags the list being offered holds.
 * @param options.sets - The visible channels, by the tags their sources are ranked under.
 * @returns The sentence, empty when a saved list leaves nothing out, since the notice then shows nothing.
 */
export function leaveNoticeLabel({ chosen, services, sets }: { chosen: boolean; services: readonly string[]; sets: readonly ChannelTagSet[] }): string {

  let leaving = 0;
  let total = 0;

  for(const { count, tags } of sets) {

    total += count;

    if(!tags.includes("direct") && !tags.some((tag) => services.includes(tag))) {

      leaving += count;
    }
  }

  const one = leaving === 1;
  const verb = (one ? " leaves" : " leave") + " your playlist and lineup, because " + (one ? "it is" : "they are");

  if(chosen) {

    return (leaving === 0) ? "" : "If you save this list, " + String(leaving) + " of your channels" + verb + " only on services you unchecked.";
  }

  return (leaving === 0) ? "Every channel stays in your playlist and lineup with this list." : "If you save this list, " + String(leaving) + " of your " +
    String(total) + " channels" + verb + " only on services left off it. Check a service to keep its channels.";
}

/**
 * Emits the browser-runtime statement that installs leaveNoticeLabel as a const inside the configuration script's IIFE, the one client script that recounts the notice.
 * The function source is serialized via Function.prototype.toString(), so the page's words and the server's never read apart.
 * @returns The script fragment that installs it, indented to sit inside the configuration script's IIFE.
 */
export function generateLeaveNoticeLabelDeclaration(): string {

  return "  const leaveNoticeLabel = " + leaveNoticeLabel.toString() + ";";
}

/**
 * Renders the notice of what a list would leave out of the playlist and lineup. It carries how many visible channels hold each set of service tags, which is what the
 * page recounts from, so a change to the list's boxes never asks the server.
 * @param options - The notice's options.
 * @param options.listing - The channel listing, which a caller already holding one passes.
 * @param options.order - The service tags the list being offered holds.
 * @returns The notice's HTML.
 */
export function generateLeaveNotice({ listing = getChannelListing(), order = offeredServiceOrder() }: { readonly listing?: readonly ChannelListingEntry[];
  readonly order?: readonly string[];
} = {}): string {

  const tagSets = readChannelTagSets(listing, isVisibleChannel);
  const label = leaveNoticeLabel({ chosen: getServiceOrder().length > 0, services: order, sets: tagSets });

  return "<p class=\"service-leave-notice\" role=\"status\" data-channel-tag-sets=\"" + escapeHtml(JSON.stringify(tagSets)) + "\"" + ((label === "") ? " hidden" : "") +
    "><span class=\"service-leave-text\">" + escapeHtml(label) + "</span></p>";
}

/**
 * Renders the side column's examples: the visible channels with the longest order, ties by name, each naming what a tune of it walks.
 * @param listing - The channel listing.
 * @returns The examples' HTML.
 */
function generateExamples(listing: readonly ChannelListingEntry[]): string {

  const examples = listing.filter(isVisibleChannel).map(({ channel, key }) => ({ key, length: getEffectiveOrder(key).length, name: channel.name ?? key }))
    .toSorted((left, right) => (right.length - left.length) || left.name.localeCompare(right.name)).slice(0, EXAMPLE_COUNT);

  if(examples.length === 0) {

    return "<div class=\"service-example\">No available sources</div>";
  }

  return examples.map(({ key, name }) => {

    const walk = getTuneWalk(key).map((sourceKey) => escapeHtml(getSourceLabel(sourceKey) ?? sourceKey)).join(" &rarr; ");

    return "<div class=\"service-example\"><span class=\"service-example-name\">" + escapeHtml(name) + "</span><span class=\"service-example-walk\">" + walk +
      "</span></div>";
  }).join("\n");
}

/**
 * Renders the link above the channel table: "Services" with the first listed services' icons, and the note of how many channels hold an order of their own, hidden at
 * zero. Channel Website has no domain to draw an icon from, so it shows the globe alone, and with no list saved no icon shows, since the user has listed nothing yet.
 * @returns The link's HTML, which a list save's answer places again.
 */
export function generateServicesLink(): string {

  const infoByTag = getServiceMeta();
  const icons = getServiceOrder().slice(0, LINK_ICON_COUNT).map((tag) => {

    if(tag === CHANNEL_WEBSITE_TAG) {

      return "<span class=\"provider-generic-icon\" title=\"Channel Website\">" + ICON_GLOBE + "</span>";
    }

    const info = infoByTag.get(tag);

    return serviceDisplaySpan(info?.displayName ?? tag, info?.domain, info?.iconUrl, false, true);
  });
  const ownOrders = countOwnOrders();

  return "<a class=\"btn btn-secondary btn-sm toolbar-icon-btn\" href=\"#channels/services\" title=\"Rank your streaming services\"><span>Services</span>" +
    "<span class=\"services-link-icons\">" + icons.join("") + "</span></a><span class=\"services-link-note\" id=\"own-order-note\"" +
    ((ownOrders === 0) ? " hidden" : "") + ">" + ownOrderLabel(ownOrders).note + "</span>";
}

/**
 * What PrismCast knows of a source's login. Only a verified or needs-login state has a time, and "untracked" is a URL the user typed, which no login is tracked for.
 */
export type SourceLogin = { readonly status: TimedLoginStatus; readonly timestamp: number } | { readonly status: Exclude<LoginStatus, TimedLoginStatus> };

// The login statuses that carry the time PrismCast read them.
type TimedLoginStatus = Extract<LoginStatus, "needsLogin" | "verified">;

/**
 * Reads a source's login: the state its sign-in subject holds. The row's icon reads it for the source the channel's record names while the walk holds that
 * source, and otherwise for the head of the channel's rank, so the icon and the panel agree. A channel's custom source and a channel the user added on no service
 * read as tracked by nothing, because no login is tracked for a URL the user typed. A source added through Browse is a service's like any variant, so it reads
 * its subject's state.
 * @param sourceKey - The source's key.
 * @returns The source's login.
 */
export function describeSourceLogin(sourceKey: string): SourceLogin {

  // The one test of a source no login is tracked for, which the tune walk's demotion reads as well, so a source this panel calls untracked never demotes for a login.
  if(isUntrackedSource(sourceKey)) {

    return { status: "untracked" };
  }

  const subject = getSourceSignInSubject(sourceKey);
  const state = subject ? getSignInState(subject) : null;

  return state ? { status: state.status, timestamp: state.timestamp } : { status: "notVerified" };
}

/**
 * Renders one source's row of the login panel. The login of a source whose tag is a sign-in record's id goes through its service, because the server chooses its
 * page, and any other source's through its own URL, because a login by channel key opens the channel's first source, which for any source but the first is
 * another service. The button closes the panel, so the login box it opens is not left beneath it, and the box gives the focus back to the row's icon through the
 * panel's opener rather than to a button the panel has hidden.
 * @param options - The row's options.
 * @param options.info - What the service list knows of the source's service, absent for a tag it does not know.
 * @param options.source - The source.
 * @returns The row's HTML.
 */
function renderSourceLoginRow({ info, source }: { info: ReturnType<typeof getAllServiceTags>[number] | undefined; source: SourceEntry }): string {

  const { status } = describeSourceLogin(source.key);
  const stateClass = loginStateClass(status);
  const target = getSignIn(source.tag) ? "data-click-action=\"" + ACTIONS.startServiceLogin + "\" data-service=\"" + escapeHtml(source.tag) + "\"" :
    "data-click-action=\"" + ACTIONS.startSourceLogin + "\" data-url=\"" + escapeHtml(getResolvedChannel(source.key)?.url ?? "") + "\"";
  const buttonClass = (status === "verified") ? "btn-secondary" : "btn-primary";
  const icon = resolveSourceIcon(source.key, info);

  return "<div class=\"login-alert-row\"><span class=\"login-alert-service\">" +
    serviceDisplaySpan(source.label, icon.domain, icon.iconUrl, true) + "</span><span class=\"login-alert-words" + stateClass +
    "\">" + LOGIN_STATE_WORDS[status] + "</span><span class=\"login-alert-actions\"><button type=\"button\" class=\"btn " + buttonClass +
    " btn-sm\" aria-label=\"Log in to " + escapeHtml(source.label) + "\" data-click-close-dropdown " + target +
    ">" + ((status === "verified") ? "Log in again" : "Log in") + "</button></span></div>";
}

/**
 * Renders a channel's login panel: its heading and a row for each source a tune of the channel can use, the sources its walk holds. The panel is where a person
 * finds one service's login, so it lists them in an order that stays put: the channel's websites first, then every other source alphabetically by the label it
 * reads, rather than in the walk's order, which automatic ranking and a recent failure move.
 * @param canonicalKey - The channel's key.
 * @returns The panel's HTML.
 */
export function generateLoginPanel(canonicalKey: string): string {

  const infoByTag = getServiceMeta();
  const name = getResolvedChannel(canonicalKey)?.name ?? canonicalKey;
  const usable = new Set(readTuneCut(canonicalKey).sources);

  // Each source with its group, read once: the channel's websites ahead of every other source, the label ordering each group.
  const placed = listChannelSources(canonicalKey).filter((source) => usable.has(source.key)).map((source) => {

    const channel = getResolvedChannel(source.key);

    return { group: ((channel !== undefined) && isChannelWebsite(channel)) ? 0 : 1, source };
  });
  const sources = placed.toSorted((a, b) => (a.group - b.group) || a.source.label.localeCompare(b.source.label, undefined, { sensitivity: "base" }))
    .map(({ source }) => source);

  return [
    "<div class=\"source-panel-heading\">Login for " + escapeHtml(name) + "'s Sources</div>",
    ...sources.map((source) => renderSourceLoginRow({ info: infoByTag.get(source.tag), source }))
  ].join("\n");
}

/**
 * Renders the shell of the panels a channel's row opens, one portal for them all: an empty place for a login panel's answer, and the health view, whose sentence and
 * channel the page sets from the icon that opened it, so the page composes no markup for it. The page shows one view at a time as it opens the panel, which the
 * stylesheet keeps out of sight until then.
 * @returns The shell's HTML.
 */
export function generateSourcePanelShell(): string {

  return "<div id=\"channel-source-panel\" class=\"dropdown-menu source-panel\" role=\"dialog\"><div class=\"source-panel-login\"></div>" +
    "<div class=\"source-panel-health\"><p class=\"source-panel-sentence\"></p><button type=\"button\" class=\"btn btn-secondary btn-sm\" data-click-action=\"" +
    ACTIONS.openChannelSources + "\" data-click-close-dropdown>Open Sources</button></div></div>";
}

/**
 * Renders the prompt the first visit after the upgrade opens: the list the upgrade left, on which the user ranks the services they have, and the choice to keep the setup
 * as it is. It renders nothing unless the prompt is owed, so a page once it is answered carries no such modal. It has no X, because each answer is a button of its own,
 * and no grip, because the list scrolls inside the modal. What keeping the setup means turns on whether a list is saved: with one the services and order stand, and with
 * none every channel tunes as it does today with no fallback.
 * @returns The modal's HTML, empty when no prompt is owed.
 */
export function generateUpgradePromptModal(): string {

  if(CONFIG.channels.servicesUpgrade !== "prompt") {

    return "";
  }

  const chosen = getServiceOrder().length > 0;
  const listing = getChannelListing();
  const order = offeredServiceOrder();

  return generateWizardModal({

    // The body sits in the Services tab's own column, so the prompt's paragraphs and list take the tab's spacing rather than running together in the modal.
    body: [
      "<div class=\"services-panel-main\">",
      "<p class=\"services-intro\">A channel is often on several services. Rank the ones you have, and PrismCast tunes each channel from the first one that works, " +
        "moving down the list when a source fails.</p>",
      "<p class=\"services-intro\">Any service choices you had set for individual channels were reset so you can set this up with the new order in view.</p>",
      "<p class=\"service-list-hint\">" + (chosen ? "These are the services you had selected, with Channel Website first and the rest alphabetical." :
        NOT_CHOSEN_LIST_NOTE) + "</p>",
      generateServiceList({ idPrefix: "prompt", listing, order }),
      generateLeaveNotice({ listing, order }),
      "<p class=\"service-list-hint\">" + (chosen ?
        "Keeping your current setup keeps the services and order shown when this opened. You can change them any time on the Services tab." :
        "Keeping your current setup changes nothing: every channel stays in your playlist and lineup and tunes as it does today, without falling back to another " +
        "service. Set your order on the Services tab to turn fallback on.") + "</p>",
      "</div>"
    ].join("\n"),
    buttons: [
      { action: ACTIONS.keepCurrentSetup, id: "services-prompt-keep", label: "Keep Current Setup", position: "right" },
      { action: ACTIONS.saveServicesPrompt, id: "services-prompt-save", label: SAVE_FIRST_LIST_LABEL, position: "right", variant: "primary" }
    ],
    closable: false,
    errorId: "services-prompt-error",
    id: "services-prompt",
    title: "Set Your Service Order"
  });
}

/**
 * Renders the Services tab: the heading and intro, the list, and a side column holding the automatic-ranking switch, the count of channels with their own order and
 * the examples. With no list saved the tab opens as the upgrade prompt does, saying so and offering a Save My Order button, and it saves nothing until that is
 * pressed, so the automatic-ranking switch is disabled and no row carries an anchor until then. The answer's panel has the list, so from there each change saves
 * once the list settles, and each anchor as it is pressed. Each service's automatic login switch saves as it is pressed whether or not a list is saved, and draws
 * as saved, so a service off a saved list keeps its saved switch, which acts again once the service is enabled. The panel carries the list the server holds,
 * which seeds the page's record of it.
 * @returns The panel's HTML.
 */
export function generateServicesPanel(): string {

  const listing = getChannelListing();
  const saved = getServiceOrder();
  const notSaved = saved.length === 0;
  const order = offeredServiceOrder();
  const ownOrders = countOwnOrders();

  return [
    "<div class=\"services-panel\" data-service-order=\"" + escapeHtml(JSON.stringify(saved)) + "\">",
    "<div class=\"services-panel-main\">",
    "<h2>Your Services</h2>",
    "<p class=\"services-intro\">PrismCast tunes each channel from the first service on this list that carries it, and moves down the list when a source fails. Drag a " +
      "service by its grip, or focus the grip and press Up or Down, to change the order.</p>",
    ...(notSaved ? [
      "<p class=\"services-intro\">You have not set an order yet, so each channel tunes from its usual source and does not fall back. Save this list to set your " +
        "order.</p>",
      "<p class=\"service-list-hint\">" + NOT_CHOSEN_LIST_NOTE + "</p>"
    ] : []),

    // The tab alone anchors services, and only once a list is saved, because a refused anchor would put back a panel holding none of the rows' unsaved changes. The
    // tab alone carries the automatic login switches too, whether or not a list is saved, and a refused switch puts back its boxes alone while none is.
    generateServiceList({ idPrefix: "services", ...(notSaved ? {} : { isAnchored: isServiceAnchored }), isAutomaticLoginSwitchOn, listing, offersLogin: true, order }),
    ...(notSaved ? [
      generateLeaveNotice({ listing, order }),
      "<button type=\"button\" class=\"btn btn-primary services-save\" data-click-action=\"" + ACTIONS.saveServiceOrder + "\">" + SAVE_FIRST_LIST_LABEL + "</button>"
    ] : []),
    "</div>",
    "<aside class=\"services-panel-side\" aria-label=\"How this list is used\">",
    "<div class=\"service-card\">",
    "<h3>Automatic Ranking</h3>",
    "<label class=\"export-option-label\"><input type=\"checkbox\" class=\"form-checkbox\" id=\"automatic-ranking\" data-change-action=\"" +
      ACTIONS.saveAutomaticRanking + "\"" + (CONFIG.channels.automaticRanking ? " checked" : "") + (notSaved ? " disabled" : "") +
      ">Rank each channel's sources automatically</label>",
    "<span>" + (notSaved ? RANKING_NEEDS_LIST_HINT : RANKING_HINT) + "</span>",
    "</div>",
    "<div class=\"service-card\" id=\"own-order-card\"" + ((ownOrders === 0) ? " hidden" : "") + ">",
    "<span id=\"own-order-count\">" + ownOrderLabel(ownOrders).sentence + "</span>",
    "<button type=\"button\" class=\"btn btn-secondary btn-sm\" data-click-action=\"" + ACTIONS.resetSourceOrders + "\">Reset to This Order</button>",
    "</div>",
    "<div class=\"service-card\">",
    "<h3>What This Order Does</h3>",
    generateExamples(listing),
    "</div>",
    "</aside>",
    "</div>"
  ].join("\n");
}
