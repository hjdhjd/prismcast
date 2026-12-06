/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * suggestions.ts: The channel selector suggestions the add form and the channel editor offer for a source's address, with the guide page a near miss suggests.
 */

import { ACTIONS, ACTION_ATTRIBUTES, PREVENT_DEFAULT_ATTRIBUTES } from "../../routes/kit/clientActions.shared.ts";
import type { ChannelSelectorData, SelectorSuggestion } from "../../routes/config/channels/table.shared.ts";
import { ancestorOf, attributeOf, elementById } from "../kit/dom.ts";
import { readBareAnswer, readBody } from "../kit/answers.ts";
import type { BareAnswer } from "../kit/answers.ts";
import { CHANNEL_SELECTOR_DATA } from "../../routes/config/channels/table.shared.ts";
import type { DiscoveredChannel } from "../../types/selection.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { hasWebScheme } from "../../utils/rules/webUrl.shared.ts";
import { ownEntry } from "../../utils/rules/plainObject.shared.ts";
import { readPageData } from "../kit/pageData.ts";
import { registerAction } from "../kit/actions/actionRegistry.ts";
import { serviceChannelsPath } from "../../routes/endpoints/services.shared.ts";
import { withScheme } from "../kit/typedAddress.ts";

// The channel selector data block, once it has been read.
let data: Nullable<ChannelSelectorData> = null;

/**
 * What the page's selector data holds for an address: the entries its site lists, whether its own hostname lists them, and the provider it resolves to.
 */
export interface AddressSelectors {

  // The entries the address's site lists, undefined when the data holds none for it.
  readonly entries: readonly SelectorSuggestion[] | undefined;

  // Whether the address's own hostname holds the entries, which keeps the hint naming the provider's guide page away.
  readonly exactMatch: boolean;

  // The slug of the provider the hostname resolves to, undefined with none.
  readonly slug: string | undefined;
}

/**
 * Reads the data the page suggests channel selectors from: from the page's data block the first time, and from what that read kept every time after, so the block
 * is parsed once whichever feature reads it first. Its tables are keyed by hostnames and slugs, and a typed address's hostname can name a member every object
 * inherits, constructor or __proto__, so every read of a table by a key goes through ownEntry and answers only what the server put there.
 * @returns The data.
 * @throws An Error naming the block when the page holds none.
 */
export function selectorData(): ChannelSelectorData {

  data ??= readPageData(CHANNEL_SELECTOR_DATA);

  return data;
}

/**
 * Resolves the hostname a provider's channels are listed under for an address's hostname: the hostname itself, then its www variant, then a provider domain it is
 * the base of, as sling.com is of watch.sling.com.
 * @param serviceByDomain - The service each provider domain belongs to.
 * @param hostname - The address's hostname.
 * @param alt - The hostname's www variant.
 * @returns The provider's hostname, or null with none.
 */
function resolveProviderHostname(serviceByDomain: ChannelSelectorData["serviceByDomain"], hostname: string, alt: string): Nullable<string> {

  if(ownEntry(serviceByDomain, hostname)) {

    return hostname;
  }

  if(ownEntry(serviceByDomain, alt)) {

    return alt;
  }

  const suffix = "." + hostname;

  return Object.keys(serviceByDomain).find((domain) => domain.endsWith(suffix)) ?? null;
}

/**
 * Parses an address as the user types it into a source's address, the add form's or a source row's. An address naming no scheme is read as https, so one typed
 * as its bare host names the site it would tune, and one naming a scheme other than the web's reads as no address, as one that does not parse does, because a
 * save refuses it, so the suggestions keep to the addresses a save accepts.
 * @param raw - The address as typed.
 * @returns The parsed address, or null when it does not parse or names a scheme other than http or https.
 */
export function parseTypedAddress(raw: string): Nullable<URL> {

  const parsed = URL.parse(withScheme(raw));

  return (parsed && hasWebScheme(parsed.protocol)) ? parsed : null;
}

/**
 * Looks up the selector entries a typed address names: its own hostname's, then its www variant's, then those of the provider domain the hostname resolves to.
 * This is the one lookup the suggestions build their list, their hint and their discovery from and the add form's station ID fill finds its match in, so the
 * fill answers every address the suggestions accept. The page's data block is read only once the address parses, since its reader throws on a page holding none.
 * @param raw - The address as typed.
 * @returns What the data holds for the address, or null when it does not parse.
 */
export function lookupAddressSelectors(raw: string): Nullable<AddressSelectors> {

  const parsed = parseTypedAddress(raw);

  if(!parsed) {

    return null;
  }

  const { channelSelectorsByDomain, serviceByDomain } = selectorData();
  const hostname = parsed.hostname;
  const alt = hostname.startsWith("www.") ? hostname.substring(4) : "www." + hostname;
  const exactMatch = ownEntry(channelSelectorsByDomain, hostname);
  const resolvedHostname = resolveProviderHostname(serviceByDomain, hostname, alt);

  return {

    entries: exactMatch ?? ownEntry(channelSelectorsByDomain, alt) ?? (resolvedHostname ? ownEntry(channelSelectorsByDomain, resolvedHostname) : undefined),
    exactMatch: exactMatch !== undefined,
    slug: resolvedHostname ? ownEntry(serviceByDomain, resolvedHostname) : undefined
  };
}

/**
 * Fills a channel selector list from its source's address: first from the entries lookupAddressSelectors finds for it in the data the page was served with, the
 * predefined channels and the provider channels discovery has cached, then from the provider discovery route, which picks up any channel the data does not hold
 * yet. A hostname that matched only through a provider's other hostname shows a hint below the address naming that provider's guide page, whose link puts the
 * page in the address.
 * @param urlInputId - The id of the address's input.
 * @param datalistId - The id of the selector list.
 */
export function updateSelectorSuggestions(urlInputId: string, datalistId: string): void {

  const urlInput = document.getElementById(urlInputId);
  const datalist = document.getElementById(datalistId);

  if(!(urlInput instanceof HTMLInputElement) || !datalist) {

    return;
  }

  datalist.replaceChildren();

  // The hint sits below the address's form row, made the first time an address needs it.
  const hintId = urlInputId + "-url-hint";
  let hint = document.getElementById(hintId);

  if(!hint) {

    hint = document.createElement("div");
    hint.id = hintId;
    hint.className = "hint url-hint";
    urlInput.closest(".form-row")?.after(hint);
  }

  hint.replaceChildren();
  hint.hidden = true;

  const found = lookupAddressSelectors(urlInput.value);

  if(!found) {

    return;
  }

  const { entries, exactMatch, slug } = found;

  for(const entry of entries ?? []) {

    const option = document.createElement("option");

    option.value = entry.value;
    option.label = entry.label;
    datalist.append(option);
  }

  // A hostname that matched only through a provider's other hostname suggests the provider's guide page, through a link whose press the dispatcher runs.
  const suggestedUrl = slug ? ownEntry(selectorData().serviceGuideUrl, slug) : undefined;

  if(!exactMatch && suggestedUrl) {

    const link = document.createElement("a");

    link.href = "#";
    link.textContent = suggestedUrl;
    link.setAttribute(ACTION_ATTRIBUTES.click, ACTIONS.useSuggestedUrl);
    link.setAttribute(PREVENT_DEFAULT_ATTRIBUTES.click, "");
    link.setAttribute("data-datalist", datalistId);
    link.setAttribute("data-url", suggestedUrl);
    link.setAttribute("data-url-input", urlInputId);
    hint.append("Did you mean ", link, "?");
    hint.hidden = false;
  }

  if(!slug) {

    return;
  }

  void addDiscoveredSelectors(slug, urlInput, datalist);
}

/**
 * Adds the provider discovery route's channels to a selector list, each selector the list does not hold yet, while the address still reads as it did when the
 * request went out. A refusal adds nothing and says nothing, since the list keeps the selectors the page was served with. Only the request and the read of its
 * answer are tried, so a throw adding the options reaches the console as itself rather than as suggestions that failed to load.
 * @param slug - The provider's slug.
 * @param urlInput - The address's input.
 * @param datalist - The selector list.
 */
async function addDiscoveredSelectors(slug: string, urlInput: HTMLInputElement, datalist: HTMLElement): Promise<void> {

  const snapshotUrl = urlInput.value;
  let read: BareAnswer<readonly DiscoveredChannel[]>;

  try {

    read = await readBareAnswer(await fetch(serviceChannelsPath(slug)), readBody<readonly DiscoveredChannel[]>);
  } catch(error) {

    // eslint-disable-next-line no-console -- The list keeps the selectors the page was served with, so the console alone says the rest did not load.
    console.warn("Channel selector suggestions failed to load.", error);

    return;
  }

  if(("refusal" in read) || (urlInput.value !== snapshotUrl)) {

    return;
  }

  const existing = new Set(Array.from(datalist.querySelectorAll("option"), (option) => option.value));

  for(const channel of read.body) {

    if(!existing.has(channel.channelSelector)) {

      const option = document.createElement("option");

      option.value = channel.channelSelector;
      option.label = channel.name;
      datalist.append(option);
    }
  }
}

/**
 * Puts the guide page a suggestion's link names in the address its hint stands under, hides the hint, and fills the address's selector list again for the guide
 * page.
 * @param link - The suggestion's link.
 */
function useSuggestedUrl(link: HTMLElement): void {

  // A source's key can hold a character a selector reads as syntax, a custom source's + or an original's :, so neither read here builds a selector from its id.
  const urlInputId = attributeOf(link, "data-url-input");
  const hint = ancestorOf(link, ".hint", HTMLElement);

  elementById(urlInputId, HTMLInputElement).value = attributeOf(link, "data-url");
  hint.replaceChildren();
  hint.hidden = true;
  updateSelectorSuggestions(urlInputId, attributeOf(link, "data-datalist"));
}

/**
 * Starts the selector suggestions: the action of the link a suggestion's hint shows below an address.
 */
export function startSuggestions(): void {

  registerAction(ACTIONS.useSuggestedUrl, (link) => {

    useSuggestedUrl(link);
  });
}
