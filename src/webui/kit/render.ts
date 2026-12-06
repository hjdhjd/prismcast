/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * render.ts: The page's markup for a service's icon and name, the drawing of each service display the page holds, and the fallback an image runs through when it
 * fails to load, with its start.
 */

import { IMAGE_FALLBACK_ATTRIBUTE, SERVICE_DISPLAY, SERVICE_ICON_CLASSES, SERVICE_ICON_TILE_CLASS, displayNameSpan,
  markedImage } from "../../routes/kit/components.shared.ts";
import { escapeHtml, html } from "../../utils/rules/markup.shared.ts";
import type { DisplayMode } from "../../routes/kit/components.shared.ts";
import type { Markup } from "../../utils/rules/markup.shared.ts";
import { placeMarkup } from "./dom.ts";
import { safeUrl } from "../../utils/rules/webUrl.shared.ts";

/* A service's icon and name are drawn through the image and name writers the channel display shares, so the service renderer escapes the name once and vets a
 * URL for its scheme before escaping it, as the channel display does, and a service's classes are the shared classes of the size the caller asks for, which the
 * stylesheet sizes.
 *
 * Every image those writers draw carries the fallback's marker, the channel logos the server draws into its rows among them, and one listener on the document
 * runs each marked image that fails to load through the fallback. An image's error does not bubble, so the listener hears it in the capture phase, and the
 * marker keeps it to the marked images: the page's own logo, which the server renders unmarked, keeps the browser's broken image.
 */

// The reader of a name's characters as a person reads them, built once because the channel table draws a service's tile on every row.
const GRAPHEMES = new Intl.Segmenter(undefined, { granularity: "grapheme" });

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
 * Starts the image fallback: one listener on the document, in the capture phase, that runs each marked image failing to load through its fallbacks, then one
 * sweep of the marked images the page holds as the listener stands, because a logo the server drew into a row can fail before the page's entry runs, its error
 * gone before any listener heard it. The sweep runs once, synchronously: an image that is complete with a natural width of zero runs through decode(), and one
 * whose decode() rejects runs through the fallback. The natural width passes over every image that loaded at no cost, Chrome and Safari reading a width above
 * zero for each, an SVG with no size of its own among them, and decode() is the platform's own answer to whether an image is usable. An image still loading
 * meets the listener instead, and one the listener has already hidden is hidden again to no effect.
 * @param signal - The page's signal, which owns the listener.
 */
export function startImageFallback(signal: AbortSignal): void {

  document.addEventListener("error", (event) => {

    if((event.target instanceof HTMLImageElement) && event.target.hasAttribute(IMAGE_FALLBACK_ATTRIBUTE)) {

      imgFallback(event.target);
    }
  }, { capture: true, signal });

  for(const image of document.querySelectorAll<HTMLImageElement>("img[" + IMAGE_FALLBACK_ATTRIBUTE + "]")) {

    if(image.complete && (image.naturalWidth === 0)) {

      void image.decode().catch(() => {

        imgFallback(image);
      });
    }
  }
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

    return displayNameSpan(textClass, safeName);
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

    return html(markedImage({ ...image, alt: html() }), displayNameSpan(textClass, safeName));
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
