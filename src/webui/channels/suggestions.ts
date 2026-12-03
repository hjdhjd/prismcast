/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * suggestions.ts: The channel selector suggestions the add form and the channel editor offer for a source's address, with the guide page a near miss suggests.
 */
import { ancestorOf, attributeOf, elementById } from "../kit/dom.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import type { ChannelSelectorData } from "../../routes/config/channels/table.shared.ts";
import type { DiscoveredChannel } from "../../types/selection.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { ownEntry } from "../../utils/plainObject.shared.ts";
import { readBody } from "../kit/answers.ts";
import { readPageData } from "../kit/pageData.ts";
import { registerAction } from "../kit/actionRegistry.ts";

// The channel selector data block, once it has been read.
let data: Nullable<ChannelSelectorData> = null;

/**
 * Reads the data the page suggests channel selectors from: from the page's data block the first time, and from what that read kept every time after, so the block
 * is parsed once whichever feature reads it first. Its tables are keyed by hostnames and slugs, and a typed address's hostname can name a member every object
 * inherits, constructor or __proto__, so every read of a table by a key goes through ownEntry and answers only what the server put there.
 * @returns The data.
 * @throws An Error naming the block when the page holds none.
 */
export function selectorData(): ChannelSelectorData {

  data ??= readPageData<ChannelSelectorData>("channel-selector-data");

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
 * Fills a channel selector list from its source's address: first from the data the page was served with, the predefined channels and the provider channels
 * discovery has cached, then from the provider discovery route, which picks up any channel the data does not hold yet. A hostname that matched only through a
 * provider's other hostname shows a hint below the address naming that provider's guide page, whose link puts the page in the address.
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

  const raw = urlInput.value;
  const parsed = URL.parse((raw && !raw.startsWith("http://") && !raw.startsWith("https://")) ? "https://" + raw : raw);

  if(!parsed) {

    return;
  }

  const { channelSelectorsByDomain, serviceByDomain, serviceGuideUrl } = selectorData();
  const hostname = parsed.hostname;
  const alt = hostname.startsWith("www.") ? hostname.substring(4) : "www." + hostname;
  const exactMatch = ownEntry(channelSelectorsByDomain, hostname);
  const resolvedHostname = resolveProviderHostname(serviceByDomain, hostname, alt);
  const slug = resolvedHostname ? ownEntry(serviceByDomain, resolvedHostname) : undefined;
  const entries = exactMatch ?? ownEntry(channelSelectorsByDomain, alt) ?? (resolvedHostname ? ownEntry(channelSelectorsByDomain, resolvedHostname) : undefined);

  for(const entry of entries ?? []) {

    const option = document.createElement("option");

    option.value = entry.value;
    option.label = entry.label;
    datalist.appendChild(option);
  }

  // A hostname that matched only through a provider's other hostname suggests the provider's guide page, through a link whose press the dispatcher runs.
  const suggestedUrl = slug ? ownEntry(serviceGuideUrl, slug) : undefined;

  if(!exactMatch && suggestedUrl) {

    const link = document.createElement("a");

    link.href = "#";
    link.textContent = suggestedUrl;
    link.setAttribute("data-click-action", ACTIONS.useSuggestedUrl);
    link.setAttribute("data-click-prevent-default", "");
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
 * request went out.
 * @param slug - The provider's slug.
 * @param urlInput - The address's input.
 * @param datalist - The selector list.
 */
async function addDiscoveredSelectors(slug: string, urlInput: HTMLInputElement, datalist: HTMLElement): Promise<void> {

  const snapshotUrl = urlInput.value;

  try {

    const response = await fetch("/services/" + slug + "/channels");
    const channels = response.ok ? await readBody<readonly DiscoveredChannel[]>(response) : null;

    if(!channels || (urlInput.value !== snapshotUrl)) {

      return;
    }

    const existing = new Set(Array.from(datalist.querySelectorAll("option"), (option) => option.value));

    for(const channel of channels) {

      if(!existing.has(channel.channelSelector)) {

        const option = document.createElement("option");

        option.value = channel.channelSelector;
        option.label = channel.name;
        datalist.appendChild(option);
      }
    }
  } catch(error) {

    // eslint-disable-next-line no-console -- The list keeps the selectors the page was served with, so the console alone says the rest did not load.
    console.warn("Channel selector suggestions failed to load.", error);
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
