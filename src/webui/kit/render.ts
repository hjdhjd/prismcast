/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * render.ts: The page's markup for a channel's logo and name and a service's icon and name, and the fallback an image runs through when it fails to load.
 */
import { SERVICE_DISPLAY, SERVICE_ICON_CLASSES, SERVICE_ICON_TILE_CLASS } from "../../routes/components.shared.ts";
import { escapeHtml, html } from "../../utils/markup.shared.ts";
import type { Markup } from "../../utils/markup.shared.ts";
import { placeMarkup } from "./dom.ts";
import { safeUrl } from "./safeUrl.ts";

/* Each renderer escapes the name once, through the escaper the server shares, and reuses it for the text and the title and alt attributes, so a caller passes the
 * raw name and this is the one escape of a channel's or a service's name wherever it is drawn: the status display, the channel table and the Browse wizard among
 * them. A URL written into an attribute that loads it is vetted for its scheme first and escaped after, escapeHtml(safeUrl(url)). A channel's classes are markup
 * each caller builds once from its class words, so they join as they stand and a draw escapes nothing more for them, and a service's are the shared classes of
 * the size the caller asks for, which the stylesheet sizes.
 *
 * Every image a renderer draws carries the fallback's marker, and one listener on the document runs each marked image that fails to load through the fallback, so
 * the markup holds no handler of its own. An image's error does not bubble, so the listener hears it in the capture phase, and the marker keeps it to the images
 * drawn here: the page's own logo, which the server renders unmarked, keeps the browser's broken image.
 */

// The attribute marking an image the fallback runs.
const FALLBACK_ATTRIBUTE = "data-img-fallback";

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

  // The configured icon's URL, empty or absent for none.
  readonly iconUrl?: string;

  // The words the title and alt attributes read, the name when absent.
  readonly label?: string;

  // How the service is drawn, logo when absent.
  readonly mode?: DisplayMode;

  // The service's name.
  readonly name: string;

  // Draws the icon and the name at the small size, a login row's and a stream's source's, rather than the standard size. False when absent.
  readonly small?: boolean;
}

/**
 * What markedImage writes on the image.
 */
interface MarkedImageOptions {

  // The image's alternative text, empty for an image a visible name stands beside.
  readonly alt: Markup;

  // The addresses the fallback tries after the source, pipe-separated, absent for none.
  readonly fallbacks?: Markup;

  // The image's class.
  readonly imageClass: Markup;

  // Loads the image when it nears the view rather than at once.
  readonly lazy?: boolean;

  // The image's source.
  readonly src: Markup;

  // The image's title.
  readonly title: Markup;
}

// Writes the image a renderer draws, marked for the fallback, so a failed load runs through it.
function markedImage({ alt, fallbacks, imageClass, lazy = false, src, title }: MarkedImageOptions): Markup {

  return html("<img ", lazy ? "loading=\"lazy\" " : "", "src=\"", src, "\" class=\"", imageClass, "\" alt=\"", alt, "\" title=\"", title, "\"",
    (fallbacks === undefined) ? "" : html(" data-fallbacks=\"", fallbacks, "\""), " ", FALLBACK_ATTRIBUTE, ">");
}

// Writes a drawn name, hidden for the name logo mode keeps as its image's fallback, which the fallback reveals once the image fails.
function nameSpan(textClass: Markup, safeName: Markup, hidden = false): Markup {

  return html("<span class=\"", textClass, "\"", hidden ? " hidden" : "", ">", safeName, "</span>");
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

    return nameSpan(textClass, safeName);
  }

  const safeLogo = escapeHtml(safeUrl(logoUrl));

  if(mode === "both") {

    return html(markedImage({ alt: html(), imageClass: logoClass, src: safeLogo, title: safeName }), nameSpan(textClass, safeName));
  }

  return html(markedImage({ alt: safeName, imageClass: logoClass, src: safeLogo, title: safeName }), nameSpan(textClass, safeName, true));
}

/**
 * Runs an image that failed to load through its fallbacks: the next address of the pipe-separated list its data-fallbacks attribute holds, or, with every
 * fallback tried, the image hidden and the sibling logo mode hid revealed, its hidden attribute removed so it takes its own class's display: a channel's name
 * reads inline, and a service's initial tile keeps the icon's box.
 * @param img - The image.
 */
function imgFallback(img: HTMLImageElement): void {

  const fallbacks = (img.getAttribute("data-fallbacks") ?? "").split("|").filter(Boolean);
  const index = Number.parseInt(img.getAttribute("data-fb-idx") ?? "0", 10);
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
export function serviceIconHtml({ domain, eager = false, iconUrl = "", label, mode = "logo", name, small = false }: ServiceIconOptions): Markup {

  const sizes = small ? SERVICE_ICON_CLASSES.small : SERVICE_ICON_CLASSES.regular;
  const safeName = escapeHtml(name);
  // eslint-disable-next-line @typescript-eslint/prefer-nullish-coalescing -- An empty label says nothing, so the name stands in as it does for an absent one.
  const safeLabel = escapeHtml(label || name);
  const textClass = html(sizes.text);

  if((mode === "text") || ((mode === "both") && !domain)) {

    return nameSpan(textClass, safeName);
  }

  const tile = (hidden: boolean): Markup => html("<span class=\"", SERVICE_ICON_TILE_CLASS, "\" title=\"", safeLabel, "\"", hidden ? " hidden" : "", ">",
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
  const image = { fallbacks: escapeHtml(fallbacks), imageClass: html(sizes.icon), lazy: !eager, src: escapeHtml(safeUrl(src)), title: safeLabel };

  if(mode === "both") {

    return html(markedImage({ ...image, alt: html() }), nameSpan(textClass, safeName));
  }

  return html(markedImage({ ...image, alt: safeLabel }), tile(true));
}

/**
 * Draws every service display span the page holds and has not drawn yet through serviceIconHtml: in logo mode for a span flagged logo-only and side by side for
 * any other. The page calls this as it loads and after each change that adds spans, a placed panel or a login panel's answer among them.
 */
export function processServiceDisplays(): void {

  const { attributes, className } = SERVICE_DISPLAY;

  for(const element of document.querySelectorAll("." + className + ":not([data-processed])")) {

    placeMarkup(element, serviceIconHtml({ domain: element.getAttribute(attributes.domain) ?? "", iconUrl: element.getAttribute(attributes.iconUrl) ?? "",
      mode: element.hasAttribute(attributes.logoOnly) ? "logo" : "both", name: element.textContent, small: element.hasAttribute(attributes.small) }));
    element.setAttribute("data-processed", "1");
  }
}
