/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * render.ts: The page's markup for a channel's logo and name and a service's icon and name, and the fallback an image runs through when it fails to load.
 */
import { escapeHtml, html } from "../../utils/markup.shared.ts";
import type { Markup } from "../../utils/markup.shared.ts";
import { placeMarkup } from "./dom.ts";
import { safeUrl } from "./safeUrl.ts";

/* Each renderer escapes the name once, through the escaper the server shares, and reuses it for the text and the title and alt attributes, so a caller passes the
 * raw name and this is the one escape of a channel's or a service's name wherever it is drawn: the status display, the channel table and the Browse wizard among
 * them. A URL written into an attribute that loads it is vetted for its scheme first and escaped after, escapeHtml(safeUrl(url)). The classes are markup each
 * caller builds once from its class words, so they join as they stand and a draw escapes nothing more for them.
 *
 * Every image a renderer draws carries the fallback's marker, and one listener on the document runs each marked image that fails to load through the fallback, so
 * the markup holds no handler of its own. An image's error does not bubble, so the listener hears it in the capture phase, and the marker keeps it to the images
 * drawn here: the page's own logo, which the server renders unmarked, keeps the browser's broken image.
 */

// The attribute marking an image the fallback runs.
const FALLBACK_ATTRIBUTE = "data-img-fallback";

// The classes processServiceDisplays draws a span's icon and name with, the small pair for a span flagged small.
const SERVICE_ICON_CLASS = html("provider-icon");
const SERVICE_ICON_CLASS_SMALL = html("provider-icon-sm");
const SERVICE_TEXT_CLASS = html("provider-icon-text");
const SERVICE_TEXT_CLASS_SMALL = html("provider-icon-text-sm");

// The reader of a name's characters as a person reads them, built once because the channel table draws a service's tile on every row.
const GRAPHEMES = new Intl.Segmenter(undefined, { granularity: "grapheme" });

/**
 * How a channel or service is drawn: its image with its name hidden as the image's fallback, its image and its name side by side, or its name alone.
 */
export type DisplayMode = "both" | "logo" | "text";

/**
 * The channel channelDisplayHtml draws, and how.
 */
export interface ChannelDisplayOptions {

  // The image's class.
  readonly logoClass: Markup;

  // The logo's URL, or empty for none.
  readonly logoUrl: string;

  // How the channel is drawn, logo when absent.
  readonly mode?: DisplayMode;

  // The channel's name.
  readonly name: string;

  // The name's class.
  readonly textClass: Markup;
}

/**
 * The service serviceIconHtml draws, and how.
 */
export interface ServiceIconOptions {

  // The service's domain, or empty for none.
  readonly domain: string;

  // Loads the icon at once rather than when it nears the view, for a surface that redraws a few icons whole.
  readonly eager?: boolean;

  // The image's class.
  readonly iconClass: Markup;

  // The configured icon's URL, empty or absent for none.
  readonly iconUrl?: string;

  // The words the title and alt attributes read, the name when absent.
  readonly label?: string;

  // How the service is drawn, logo when absent.
  readonly mode?: DisplayMode;

  // The service's name.
  readonly name: string;

  // The name's class.
  readonly textClass: Markup;
}

/**
 * Draws a channel's logo and name. Logo mode, the default, shows the logo with the name hidden as the image's fallback; both shows the logo and the name side by
 * side, the image hidden when it fails; and text, or no logo, shows the name alone.
 * @param options - The channel and how it is drawn.
 * @returns The markup.
 */
export function channelDisplayHtml({ logoClass, logoUrl, mode = "logo", name, textClass }: ChannelDisplayOptions): Markup {

  const safeName = escapeHtml(name);

  if((mode === "text") || !logoUrl) {

    return html("<span class=\"", textClass, "\">", safeName, "</span>");
  }

  const safeLogo = escapeHtml(safeUrl(logoUrl));

  if(mode === "both") {

    return html("<img src=\"", safeLogo, "\" class=\"", logoClass, "\" alt=\"\" title=\"", safeName, "\" ", FALLBACK_ATTRIBUTE, "><span class=\"", textClass, "\">",
      safeName, "</span>");
  }

  return html("<img src=\"", safeLogo, "\" class=\"", logoClass, "\" alt=\"", safeName, "\" title=\"", safeName, "\" ", FALLBACK_ATTRIBUTE, "><span class=\"",
    textClass, "\" hidden>", safeName, "</span>");
}

/**
 * Runs an image that failed to load through its fallbacks: the next address of the pipe-separated list its data-fallbacks attribute holds, or, with every
 * fallback tried, the image hidden and the sibling logo mode hid revealed, its hidden attribute removed so it takes its own class's display: a channel's name
 * reads inline, and a service's initial tile keeps the icon's box.
 * @param img - The image.
 */
function imgFallback(img: HTMLImageElement): void {

  const fallbacks = (img.getAttribute("data-fallbacks") ?? "").split("|").filter(Boolean);
  const index = parseInt(img.getAttribute("data-fb-idx") ?? "0", 10);
  const next = fallbacks[index];

  if(next !== undefined) {

    img.setAttribute("data-fb-idx", String(index + 1));
    img.src = next;

    return;
  }

  img.hidden = true;

  const sibling = img.nextElementSibling;

  if((sibling instanceof HTMLElement) && sibling.hidden) {

    sibling.hidden = false;
  }
}

/**
 * Starts the image fallback: one listener on the document, in the capture phase, that runs each marked image failing to load through its fallbacks.
 * @param signal - The page's signal, which owns the listener.
 */
export function startImageFallback(signal: AbortSignal): void {

  document.addEventListener("error", (event) => {

    if((event.target instanceof HTMLImageElement) && event.target.hasAttribute(FALLBACK_ATTRIBUTE)) {

      imgFallback(event.target);
    }
  }, { capture: true, signal });
}

/**
 * Reads the first character a person reads in a name, which a service's tile shows: a whole grapheme, so a flag, a joined emoji or a letter with its combining
 * mark stands whole where a code unit or a code point would split it.
 * @param name - The name.
 * @returns The first character, or the empty string for a name with none.
 */
function initialOf(name: string): string {

  return GRAPHEMES.segment(name).containing(0)?.segment ?? "";
}

/**
 * Draws a service's icon and name, as channelDisplayHtml draws a channel's. The icon's source runs from the configured icon, when one is given, through the
 * domain's Apple touch icon to its favicon, the addresses after the first held in the image's data-fallbacks attribute for the fallback. In logo mode a service
 * is its icon alone, so where no icon can show the name's initial stands in a tile titled with the label: at once with no domain to draw from, and as the hidden
 * sibling the fallback reveals once every fallback fails. The tile keeps an icon's box, so a run of icons keeps its spacing. The images load lazily, because the
 * channel table draws one per row, those Show disabled hides among them, unless eager asks for them at once: a surface that redraws a few icons whole, as the
 * dashboard does on every expand, would otherwise show each blank until the page lays out, then draw it in.
 * @param options - The service and how it is drawn.
 * @returns The markup.
 */
export function serviceIconHtml({ domain, eager = false, iconClass, iconUrl = "", label, mode = "logo", name, textClass }: ServiceIconOptions): Markup {

  const safeName = escapeHtml(name);
  // eslint-disable-next-line @typescript-eslint/prefer-nullish-coalescing -- An empty label says nothing, so the name stands in as it does for an absent one.
  const safeLabel = escapeHtml(label || name);
  const loading = eager ? "" : "loading=\"lazy\" ";

  if((mode === "text") || ((mode === "both") && !domain)) {

    return html("<span class=\"", textClass, "\">", safeName, "</span>");
  }

  const tile = (hidden: boolean): Markup => html("<span class=\"provider-icon-tile\" title=\"", safeLabel, "\"", hidden ? " hidden" : "", ">",
    escapeHtml(initialOf(name)), "</span>");

  if(!domain) {

    return tile(false);
  }

  const touchIcon = "https://" + domain + "/apple-touch-icon.png";
  const favicon = "https://" + domain + "/favicon.ico";
  const src = iconUrl || touchIcon;
  const fallbacks = (iconUrl ? [ touchIcon, favicon ] : [favicon]).join("|");

  // The source is vetted for its scheme, because a configured icon can be any URL, then escaped. The fallbacks are built from the domain over a fixed https
  // scheme, so they need escaping alone, and the fallback reads the decoded attribute back into the image's src, so escaping keeps the attribute safe without
  // altering the URLs it loads.
  const safeSrc = escapeHtml(safeUrl(src));
  const safeFallbacks = escapeHtml(fallbacks);

  if(mode === "both") {

    return html("<img ", loading, "src=\"", safeSrc, "\" class=\"", iconClass, "\" alt=\"\" title=\"", safeLabel, "\" data-fallbacks=\"", safeFallbacks, "\" ",
      FALLBACK_ATTRIBUTE, "><span class=\"", textClass, "\">", safeName, "</span>");
  }

  return html("<img ", loading, "src=\"", safeSrc, "\" class=\"", iconClass, "\" alt=\"", safeLabel, "\" title=\"", safeLabel, "\" data-fallbacks=\"", safeFallbacks,
    "\" ", FALLBACK_ATTRIBUTE, ">", tile(true));
}

/**
 * Draws every service display span the page holds and has not drawn yet through serviceIconHtml: in logo mode for a span flagged logo-only and side by side for
 * any other. The page calls this as it loads and after each change that adds spans, a placed panel or a login panel's answer among them.
 */
export function processServiceDisplays(): void {

  for(const element of document.querySelectorAll(".provider-display:not([data-processed])")) {

    const small = element.hasAttribute("data-sm");

    placeMarkup(element, serviceIconHtml({ domain: element.getAttribute("data-domain") ?? "", iconClass: small ? SERVICE_ICON_CLASS_SMALL : SERVICE_ICON_CLASS,
      iconUrl: element.getAttribute("data-icon-url") ?? "", mode: element.hasAttribute("data-logo-only") ? "logo" : "both", name: element.textContent,
      textClass: small ? SERVICE_TEXT_CLASS_SMALL : SERVICE_TEXT_CLASS }));
    element.setAttribute("data-processed", "1");
  }
}
