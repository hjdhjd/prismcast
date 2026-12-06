/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * rankedRows.shared.ts: Where a held row would land, how fast its scrolling ancestor moves and how its rows move, the classes a held row and its list take, and a
 * located row's highlight, its class and how long it lasts, which the server's stylesheet, the page's reorder control and its row locator read.
 */

// How long a row takes to slide into a place, read by the stylesheet's slide transition, the reorder control's glide and the stylesheet's fade of a dialog's
// entrance, which takes the slide's length.
export const ROW_SLIDE_MS = 180;

// The curve a row slides along, read by those same readers, the dialog's entrance fade among them.
export const ROW_SLIDE_EASING = "cubic-bezier(0.2, 0.8, 0.2, 1)";

// The shadow a lifted row casts: one geometry, in the theme's lift shade, which a dark surface takes stronger. The stylesheet's lift rule reads it, and a glide
// reads that rule back through the row's computed style.
export const ROW_LIFT_SHADOW = "0 2px 12px var(--shadow-lift)";

// The class a held row takes while it is lifted: the reorder control puts it on at the press and takes it off as the row lands, the stylesheet draws the lift
// from it, and a glide reads that lift back through the row's computed style.
export const ROW_LIFTED_CLASS = "service-row-lifted";

// The class a list takes while it holds a row, by which the stylesheet slides every other row of the list into its new place.
export const LIST_SLIDING_CLASS = "service-list-sliding";

// How long the highlight of a row the login alert's link located lasts, whatever the motion preference. The stylesheet alone reads it, since the animation's own
// end takes the highlight's class off the row.
export const ROW_LOCATED_MS = 2000;

// The class a row the login alert's link located takes for its highlight. The page's row locator puts it on and takes it off, the stylesheet draws the highlight
// from it, and the stylesheet's guard for reduced motion spares it, so the highlight's still outline holds for its whole length.
export const ROW_LOCATED_CLASS = "service-row-located";

// A row's top and bottom, or the visible top and bottom of what a list scrolls in.
interface VerticalSpan {

  readonly bottom: number;
  readonly top: number;
}

/**
 * Reads what a pointer's height means to a held row, every number here read off the page by the kit's reorder control, so a row can test the geometry with no layout.
 * The landing reads where each other row stood at the press and where the pointer stands in the list, so a row with its Settings open counts as the one tall row it is,
 * a pointer past the last row lands it last, and nothing the hold draws moves the answer. Near an edge of what the list scrolls in the list scrolls, faster the deeper
 * the pointer goes and no faster once it leaves.
 * @param options - What the reading reads.
 * @param options.edges - The visible top and bottom of what the list scrolls in, in the viewport.
 * @param options.homes - The top and bottom of each row the held row moves among, the held row left out, in their order and in the list.
 * @param options.pointerInList - The pointer's height in the list: its height there at the press, its travel and the scroll since the press, never clamped.
 * @param options.pointerInViewport - The pointer's height in the viewport.
 * @returns How many of those rows' middles the pointer has reached, and the pixels to scroll for one frame, negative for up and zero away from the edges.
 */
export function readRowLanding({ edges, homes, pointerInList, pointerInViewport }: {
  readonly edges: VerticalSpan; readonly homes: readonly VerticalSpan[]; readonly pointerInList: number; readonly pointerInViewport: number;
}): { gap: number; scroll: number } {

  const zone = 48;
  const fastest = 14;
  const gap = homes.findIndex(({ bottom, top }) => pointerInList < ((top + bottom) / 2));
  const above = (edges.top + zone) - pointerInViewport;
  const below = pointerInViewport - (edges.bottom - zone);
  const step = Math.ceil((Math.min(Math.max(above, below), zone) / zone) * fastest);

  return { gap: (gap === -1) ? homes.length : gap, scroll: (above > 0) ? -step : ((below > 0) ? step : 0) };
}
