/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * menus.ts: The rules of the components layer for the menus and panels every toolbar, header and row control opens, and their items, with the distance a menu
 * opens from its button and the room it keeps from the window's edge.
 */

import { MEDIA } from "../widths.ts";
import { NO_TEXT_SELECTION } from "../base.ts";
import { ON_LOGS } from "../pages/logs.ts";
import { glassRules } from "../glass.ts";

/**
 * The distance a menu opens from its button, in pixels.
 */
export const MENU_GAP = 6;

/**
 * The room a menu keeps between itself and the window's edge, in pixels.
 */
export const MENU_EDGE_ROOM = 10;

/**
 * Generates the rules of the menus, their items and their dividers.
 * @returns CSS rules as a string.
 */
export function generateMenuStyles(): string {

  // A menu's height in the room on the side of its button it opens toward, less its gap and the edge room.
  const roomHeight = "max-height: calc(100% - " + String(MENU_GAP + MENU_EDGE_ROOM) + "px);";

  return [

    ".dropdown { display: inline-block; }",

    /* The shared menu primitive every toolbar, header and row menu on the page uses, a panel among them: an auto popover, which the browser keeps hidden until its
     * button invokes it, placed by CSS anchor positioning against its button, which it follows through a scroll within the kit's distance, the page script's
     * MENU_SCROLL_CLOSE_DISTANCE in src/webui/kit/dropdowns.ts, and the kit closes it past that distance. The rule's own placement, under its button with its
     * left edge at the button's, keeps a bottom margin of the window's height, which no window has room for, so the menu takes it only when no
     * listed placement holds it, and where the menu then stands is the browser's choice, the window's top in Chrome on a page that does not scroll. Each listed
     * placement sets that margin back, so every browser chooses among the listed placements alone, whether or not it weighs a rule's own placement with them, trying
     * them in the order of the height each leaves the menu, the most first, and taking the first that holds it. Beside its button the menu opens under it or above
     * it at the drawn distance, its left edge at the button's or flipped leftward to its right edge at the button's, since a flip turns the margin with the menu, so
     * a menu whose button stands in the window's lower half opens above it. Chrome reads no more than five entries of a fallback list, so each list is short and
     * split by what a width needs. Past a phone's width the room on a button's wider side holds the menu's least width, and the list is the placements beside the
     * button. At a phone's width a button mid-window can leave neither side that room, and the full-width placements take the place of the leftward ones. There each
     * placement above a button is a rule of its own that states its own height. The bar caps a tab panel's menus to keep the tab bar's room at the window's foot,
     * and a flip turns a placement's margins but leaves its sizes alone, so a flipped placement would hold a menu above its button to that cap too, while a
     * placement's own height outranks the cap, which then holds under a button alone.
     *
     * The containing block is the room on the chosen side, so the menu is no taller than that room less its gap and the edge room, scrolling inside itself when
     * it is taller, and a scroll that reaches its end stays in it. Its width is held to that room less the edge room too, so it narrows to the room on its side
     * down to its least width before that side is refused for it. The full-width placement opens it under its button or above it, centered on its button at
     * its own width inside the window's edge room. A cap another module measures against the window outranks the room on a side: the bar's menus and a channel
     * row's source panel are each held to the window less a margin of their own. The browser's own popover box is set aside for the dense glass, whose fill
     * keeps a menu's text readable over a busy page, at the dialog radius, its color inherited from where the menu stands in the page. While Logs shows the menu
     * draws opaque, since the log viewer, dark in every mode, scrolls under it.
     */
    ".dropdown-menu { inset: auto; margin: " + String(MENU_GAP) + "px 0 100vh; position-area: bottom span-right; position-try-order: most-height; " +
      "position-try-fallbacks: --menu-beside, --menu-beside flip-block, --menu-beside flip-inline, --menu-beside flip-block flip-inline; box-sizing: border-box; " +
      "min-width: 216px; max-width: calc(100% - " + String(MENU_EDGE_ROOM) + "px); " + roomHeight + " " +
      "overflow-y: auto; overscroll-behavior: contain; padding: 6px; border: none; border-radius: var(--radius-dialog); color: inherit; " +
      "font-size: var(--type-control); }",
    glassRules({ fill: "dense", opaqueFor: ON_LOGS + " .dropdown-menu", selector: ".dropdown-menu", shape: "floating" }),
    "@position-try --menu-beside { margin-bottom: 0; }",
    "@position-try --menu-wide { position-area: bottom span-all; margin: " + String(MENU_GAP) + "px " + String(MENU_EDGE_ROOM) + "px 0; }",
    "@position-try --menu-above { position-area: top span-right; margin: 0 0 " + String(MENU_GAP) + "px; " + roomHeight + " }",
    "@position-try --menu-wide-above { position-area: top span-all; margin: 0 " + String(MENU_EDGE_ROOM) + "px " + String(MENU_GAP) + "px; " + roomHeight + " }",
    MEDIA.phone + " { .dropdown-menu { position-try-fallbacks: --menu-beside, --menu-above, --menu-wide, --menu-wide-above; } }",

    // A menu's item is a button drawn as the full-width row it holds, in the menu's font rather than a button's own, its corners rounded inside the menu's and
    // washed by the quiet fill under the pointer. An item's icon takes one quiet color, whatever its kind, but for an item that removes what it names.
    ".dropdown-item { display: block; box-sizing: border-box; width: 100%; padding: 7px 10px; border: none; border-radius: var(--radius-md); background: none; " +
      "color: var(--text-primary); font: inherit; text-align: left; cursor: pointer; }",
    ".dropdown-item:hover { background: var(--surface-quiet); }",
    ".dropdown-item-icon { display: flex; align-items: center; gap: 10px; }",
    ".dropdown-item-icon svg { flex-shrink: 0; color: var(--text-secondary); }",

    // An item whose act removes what it names reads in the danger's text color, its icon with it.
    ".dropdown-item-danger, .dropdown-item-danger.dropdown-item-icon svg { color: var(--text-danger); }",

    // An option that qualifies the item above it, set in under it at the hint step.
    ".dropdown-option { display: block; padding: 2px 12px 6px 24px; color: var(--text-secondary); font-size: var(--type-hint); cursor: pointer; " +
      NO_TEXT_SELECTION + " }",

    // A divider runs the menu's whole width, through its padding, in the hairline.
    ".dropdown-divider { height: 1px; margin: 6px -6px; background: var(--border-hairline); }"
  ].join("\n");
}
