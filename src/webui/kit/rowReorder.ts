/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * rowReorder.ts: The one reorder control, for every surface that ranks rows: the service lists and the channel editor's source rows.
 */
import { ROW_SLIDE_EASING, ROW_SLIDE_MS, readRowLanding } from "../../routes/root/rowLanding.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { elementIn } from "./dom.ts";

/* Each ranked row holds a grip, a real button, and only what a surface does once a move lands differs, which it passes as onMove, told the row, along with rowsOf,
 * the rows that row moves among. The listeners are delegated on a root that outlives a panel or form the server replaces. A press on a grip moves no node until it
 * lets go: the row lifts and follows the pointer, the rows between its home and its landing slide aside as their numbers follow, and the nearest scrolling ancestor
 * scrolls near its edges once the pointer has travelled, because a row in a modal scrolls inside its content and a row on the Services tab with the page. Pointer
 * events carry mouse and touch down the one path, the grip alone taking touch-action: none so a page still scrolls by its rows.
 *
 * The press measures every row, and the landing reads those homes and the pointer's own height for as long as the hold stands, so nothing the hold draws moves the
 * answer. A release lands. A hold also ends on the pointer's cancel, on Escape, when the tab hides, when no button stays down, and on the next primary press
 * anywhere, the buttonless move and the next press being how a release lost to a menu or another window shows itself, and when the rows or the list's height stop
 * matching the press, which is what a surface replacing the rows, a removal, a closing modal or a rewrap each do. One check on every frame and at the release reads
 * that last case, so a surface need not know a row is held, and one that waits for a hold before it places anything passes onHold, told true at the press and false
 * at the hold's end. Every end goes through one exit, and only the release moves a node, so a Save right after it reads the new order. The glide is drawn afterward
 * from the rows' old screen positions, which leaves no timer, flag or class for a missed event to strand. Each listener a hold adds is on one signal and the frame is
 * cancelled with it, so nothing outlives the hold. The kit holds the control because the setup wizard's list is one of its surfaces.
 */

/**
 * What a surface hands the reorder control.
 */
export interface RowReorderOptions {

  // Told true as a hold starts and false as it ends, for a surface that waits for a hold before it places anything.
  readonly onHold?: (holding: boolean) => void;

  // Told the row once a move lands, after the hold has ended.
  readonly onMove: (row: HTMLElement) => void;

  // The rows a row moves among.
  readonly rowsOf: (row: HTMLElement) => HTMLElement[];

  // The page's signal, which owns the root's listeners and every hold's.
  readonly signal: AbortSignal;
}

/**
 * What a glide draws: the row that moved, none where no row did, every row that may have moved, and the top each stood at, or undefined for none.
 */
export interface GlideOptions {

  readonly moved?: HTMLElement;
  readonly rows: readonly HTMLElement[];
  readonly topOf: (row: HTMLElement) => number | undefined;
}

/**
 * What a move's announcement says: the row's name, the row, the rows it moved among, and the list's role=status node it is said through.
 */
export interface RowMoveOptions {

  readonly name: string;
  readonly row: Element;
  readonly rows: readonly Element[];
  readonly status: Element;
}

// A row's top and bottom in its list, and its height.
interface RowHome {

  readonly bottom: number;
  readonly height: number;
  readonly top: number;
}

// A hold, from its press to its one exit.
interface Hold {

  frame: number;
  framesWithoutButton: Nullable<number>;
  readonly from: number;
  gap: number;
  readonly grip: HTMLElement;
  readonly height: number;
  readonly homeTop: number;
  readonly homes: readonly RowHome[];
  readonly list: HTMLElement;
  readonly listHeight: number;
  readonly listening: AbortController;
  readonly others: readonly HTMLElement[];
  readonly pointerId: number;
  readonly pressInList: number;
  readonly pressScroll: number;
  readonly pressY: number;
  readonly row: HTMLElement;
  readonly rows: readonly HTMLElement[];
  readonly scroller: Element;
  scrolls: boolean;
  y: number;
}

// How many frames a hold waits, past a move with no button, for the release that a browser sends just after it.
const FRAMES_WITHOUT_BUTTON = 6;

// How far the pointer travels from the press, in pixels, before the list scrolls near its edges.
const SCROLL_TRAVEL = 10;

/**
 * Reads what a list scrolls in: the row's nearest ancestor that scrolls, or with none the page. An ancestor counts by its style, overflowing or not, so a row in a
 * short modal never scrolls the locked page behind it.
 * @param row - The row.
 * @returns What the list scrolls in.
 */
function nearestScroller(row: HTMLElement): Element {

  for(let node = row.parentElement; node && (node !== document.body); node = node.parentElement) {

    if([ "auto", "scroll" ].includes(window.getComputedStyle(node).overflowY)) {

      return node;
    }
  }

  return document.scrollingElement ?? document.documentElement;
}

/**
 * Says where a row went through a list's status node, the only thing that tells a screen reader, because the grip names no rank.
 * @param options - The move.
 */
export function announceRowMove({ name, row, rows, status }: RowMoveOptions): void {

  status.textContent = name + " moved to " + String(rows.indexOf(row) + 1) + " of " + String(rows.length) + ".";
}

/**
 * Writes each row's number from its place among the rows given. Every write of a ranked row's number goes through here, a hold's and a service list's alike.
 * @param rows - The rows.
 */
export function writeRowRanks(rows: readonly Element[]): void {

  for(const [ index, row ] of rows.entries()) {

    elementIn(row, ".service-rank", HTMLElement).textContent = String(index + 1);
  }
}

/**
 * Cancels every glide the rows are drawing.
 * @param rows - The rows.
 */
function cancelRowGlides(rows: readonly Element[]): void {

  for(const row of rows) {

    for(const animation of row.getAnimations()) {

      animation.cancel();
    }
  }
}

/**
 * Reads where each row stands on screen.
 * @param rows - The rows.
 * @returns Each row's top.
 */
function readRowTops(rows: readonly Element[]): Map<Element, number> {

  return new Map(rows.map((row) => [ row, row.getBoundingClientRect().top ]));
}

/**
 * Reads what the row that moved wears for its glide, off the stylesheet's lift rule, which stays the one home of the look, so a keyframe holds resolved values.
 * @param row - The row.
 * @returns The lift's background, shadow and stacking.
 */
function readRowLift(row: Element): Keyframe {

  row.classList.add("service-row-lifted");

  const { backgroundColor, boxShadow, zIndex } = window.getComputedStyle(row);

  row.classList.remove("service-row-lifted");

  return { backgroundColor, boxShadow, zIndex };
}

/**
 * Draws each row from the top it stood at to the top it stands at, the row that moved above the others and opaque. The page already holds the final order, and an
 * animation that runs out leaves nothing behind. A row with no old top, or standing where it stood, draws nothing, and neither does any row under a reduced-motion
 * preference. A surface calls this too, for rows a save's panel replaced, so an old top is told by a function rather than kept on the row.
 * @param options - The rows and their old tops.
 */
export function glideRows({ moved, rows, topOf }: GlideOptions): void {

  if(window.matchMedia("(prefers-reduced-motion: reduce)").matches) {

    return;
  }

  for(const row of rows) {

    const { top } = row.getBoundingClientRect();
    const distance = (topOf(row) ?? top) - top;

    if(distance === 0) {

      continue;
    }

    const lift = (row === moved) ? readRowLift(row) : {};

    row.animate([ { ...lift, transform: "translateY(" + String(distance) + "px)" }, { ...lift, transform: "none" } ],
      { duration: ROW_SLIDE_MS, easing: ROW_SLIDE_EASING });
  }
}

/**
 * Starts the reorder control on a root.
 * @param root - The root the listeners are delegated on, which outlives the rows a surface replaces.
 * @param options - What a move does, and the rows a row moves among.
 */
export function createRowReorder(root: HTMLElement, { onHold, onMove, rowsOf, signal }: RowReorderOptions): void {

  let held: Nullable<Hold> = null;

  // The row a grip moves, and none for a grip whose row is out of the rows that move.
  const rowOfGrip = (target: Nullable<EventTarget>): Nullable<HTMLElement> => {

    const row = (target instanceof Element) ? target.closest(".service-grip")?.closest(".service-row, .source-row") : null;

    return ((row instanceof HTMLElement) && rowsOf(row).includes(row)) ? row : null;
  };

  // Whether the held row still stands where it was picked up: on the page, shown, in a list of the height it had, and among the same rows in the same order. A
  // rotation, a resize that rewraps a row, or a row added or opened mid-hold each make the homes the press measured wrong. The row's own form is gone with the
  // row, so this reads the page first.
  const isHeldRowInPlace = (hold: Hold): boolean => {

    if(!hold.row.checkVisibility() || (hold.list.clientHeight !== hold.listHeight)) {

      return false;
    }

    const rows = rowsOf(hold.row);

    return (rows.length === hold.rows.length) && rows.every((row, index) => row === hold.rows[index]);
  };

  // How far the pointer has carried the held row since the press, the list's scroll among it.
  const heldTravel = (hold: Hold): number => (hold.y - hold.pressY) + (hold.scroller.scrollTop - hold.pressScroll);

  const readLanding = (hold: Hold): { gap: number; scroll: number } => {

    const edges = (hold.scroller === document.scrollingElement) ? { bottom: window.innerHeight, top: 0 } : hold.scroller.getBoundingClientRect();

    return readRowLanding({ edges, homes: hold.homes, pointerInList: hold.pressInList + heldTravel(hold), pointerInViewport: hold.y });
  };

  // Draw the hold: the held row at the pointer, kept within the list so the list's overflow clips nothing, a clamp on the drawing alone, and with a new landing
  // each row between its home and that landing aside by the held row's height, which the stylesheet slides, and every number at the place its row shows.
  const drawHold = (hold: Hold, gap: number): void => {

    const { from, height, homeTop, listHeight, others, row } = hold;

    row.style.transform = "translateY(" + String(Math.min(Math.max(heldTravel(hold), -homeTop), listHeight - height - homeTop)) + "px)";

    if(gap === hold.gap) {

      return;
    }

    hold.gap = gap;

    for(const [ index, other ] of others.entries()) {

      const isAside = (index < from) ? (index >= gap) : (index < gap);

      other.style.transform = isAside ? "translateY(" + String((index < from) ? height : -height) + "px)" : "";
    }

    writeRowRanks(others.toSpliced(gap, 0, row));
  };

  /* The one way out of a hold. It reads where each row stands on screen, which a slide still running counts in, ends the hold, moves the node on a landing and
   * then draws the rows from where they stood. A move runs onMove after the hold has ended, since what a surface does with it can replace the rows, and before
   * the glide, which reads where the rows stand once the surface has finished. Moving the row takes the focus out of its grip, so the grip takes it back. An end
   * that moves no node writes the numbers back from the rows as they read then, and with the held row off the page leaves them to the surface or the server that
   * took it. A row out of place has nothing to draw, because its tops describe a page that has changed. The surface hears the end last, because what it places
   * then replaces the rows this has just finished with.
   */
  const endHold = (hold: Hold, lands = false): void => {

    const { frame, from, grip, list, listening, others, pointerId, row, rows } = hold;
    const inPlace = isHeldRowInPlace(hold);
    const gap = (lands && inPlace) ? readLanding(hold).gap : from;
    const tops = inPlace ? readRowTops(rows) : null;

    held = null;
    cancelAnimationFrame(frame);
    listening.abort();

    if(grip.hasPointerCapture(pointerId)) {

      grip.releasePointerCapture(pointerId);
    }

    list.classList.remove("service-list-sliding");
    row.classList.remove("service-row-lifted");

    for(const each of rows) {

      each.style.transform = "";
    }

    if(gap !== from) {

      const before = others[gap];

      if(before) {

        before.before(row);
      } else {

        others.at(-1)?.after(row);
      }

      grip.focus({ preventScroll: true });
      onMove(row);
    } else if(row.isConnected) {

      writeRowRanks(rowsOf(row));
    }

    if(tops) {

      glideRows({ moved: row, rows, topOf: (each) => tops.get(each) });
    }

    onHold?.(false);
  };

  // The list scrolls only once the pointer has travelled from the press, so a still press or a tap on a grip near an edge never scrolls it.
  const onFrame = (hold: Hold): void => {

    if(!isHeldRowInPlace(hold)) {

      endHold(hold);

      return;
    }

    if((hold.framesWithoutButton !== null) && (++hold.framesWithoutButton > FRAMES_WITHOUT_BUTTON)) {

      endHold(hold);

      return;
    }

    const { gap, scroll } = readLanding(hold);

    if(hold.scrolls && (scroll !== 0)) {

      hold.scroller.scrollTop += scroll;
    }

    drawHold(hold, gap);
    hold.frame = requestAnimationFrame(() => {

      onFrame(hold);
    });
  };

  /* A press during a glide cancels it first, so the homes it measures are true. A Control-click on a Mac opens a menu that swallows the release, so it holds
   * nothing. The grip takes the focus at the press, which a Safari button click does not give it, so Up and Down work from where a drag ends and a landing's panel
   * keeps it. Escape is held by the capture phase and marked handled, so a modal's Escape, which reads the mark, stays open beneath it. The next primary press is
   * read in the capture phase too, so it ends a hold whose release went missing before it reaches this listener, and it goes on to start a clean hold of its own on
   * a grip, unless what the surface places at that end replaces the grip.
   */
  root.addEventListener("pointerdown", (event) => {

    const row = rowOfGrip(event.target);

    if(!row || held || (event.button !== 0) || !event.isPrimary || event.ctrlKey) {

      return;
    }

    const grip = row.querySelector(".service-grip");
    const list = row.parentElement;

    if(!(grip instanceof HTMLElement) || !list) {

      return;
    }

    const rows = rowsOf(row);

    cancelRowGlides(rows);

    const listTop = list.getBoundingClientRect().top + list.clientTop;
    const homes = rows.map((each): RowHome => {

      const { height, top } = each.getBoundingClientRect();

      return { bottom: (top - listTop) + height, height, top: top - listTop };
    });

    const from = rows.indexOf(row);
    const home = homes[from];

    if(!home) {

      return;
    }

    const scroller = nearestScroller(row);
    const listening = new AbortController();
    const hold: Hold = { frame: 0, framesWithoutButton: null, from, gap: from, grip, height: home.height, homeTop: home.top, homes: homes.toSpliced(from, 1),
      list, listHeight: list.clientHeight, listening, others: rows.toSpliced(from, 1), pointerId: event.pointerId, pressInList: event.clientY - listTop,
      pressScroll: scroller.scrollTop, pressY: event.clientY, row, rows, scroller, scrolls: false, y: event.clientY };
    const holdSignal = AbortSignal.any([ listening.signal, signal ]);
    const ofHeldPointer = (handler: (next: PointerEvent) => void) => (next: PointerEvent): void => {

      if(next.pointerId === hold.pointerId) {

        handler(next);
      }
    };

    held = hold;
    grip.setPointerCapture(event.pointerId);
    grip.focus({ preventScroll: true });
    row.classList.add("service-row-lifted");
    list.classList.add("service-list-sliding");

    // A browser sends a move with no button as the button lifts, just before the release, so the release still lands the row. Only when none follows within a few
    // frames, which the frame loop counts, has the release gone missing.
    document.addEventListener("pointermove", ofHeldPointer((moved) => {

      hold.framesWithoutButton = (moved.buttons === 0) ? (hold.framesWithoutButton ?? 0) : null;
      hold.y = moved.clientY;
      hold.scrolls ||= Math.abs(moved.clientY - hold.pressY) >= SCROLL_TRAVEL;
    }), { signal: holdSignal });

    // A release reads its own height, because it can come with no frame between it and the press.
    document.addEventListener("pointerup", ofHeldPointer((released) => {

      hold.y = released.clientY;
      endHold(hold, true);
    }), { signal: holdSignal });

    document.addEventListener("pointercancel", ofHeldPointer(() => {

      endHold(hold);
    }), { signal: holdSignal });

    document.addEventListener("pointerdown", (next) => {

      if(next.isPrimary) {

        endHold(hold);
      }
    }, { capture: true, signal: holdSignal });

    document.addEventListener("visibilitychange", () => {

      if(document.hidden) {

        endHold(hold);
      }
    }, { signal: holdSignal });

    document.addEventListener("keydown", (pressed) => {

      if(pressed.key !== "Escape") {

        return;
      }

      pressed.preventDefault();
      endHold(hold);
    }, { capture: true, signal: holdSignal });

    hold.frame = requestAnimationFrame(() => {

      onFrame(hold);
    });
    onHold?.(true);
  }, { signal });

  // A focused grip moves its row one place with Up and Down. The neighbor is the node that moves, so the grip keeps the focus, and a press at an end moves nothing
  // and leaves the page unscrolled. The tops are read first and a running glide cancelled before anything else reads the page, so a key held down carries each
  // glide on from where the row stands.
  root.addEventListener("keydown", (event) => {

    const row = [ "ArrowDown", "ArrowUp" ].includes(event.key) ? rowOfGrip(event.target) : null;

    if(!row || held) {

      return;
    }

    event.preventDefault();

    const rows = rowsOf(row);
    const isUp = event.key === "ArrowUp";
    const neighbor = rows[rows.indexOf(row) + (isUp ? -1 : 1)];

    if(!neighbor) {

      return;
    }

    const tops = readRowTops(rows);

    cancelRowGlides(rows);

    if(isUp) {

      row.after(neighbor);
    } else {

      row.before(neighbor);
    }

    onMove(row);
    glideRows({ moved: row, rows, topOf: (each) => tops.get(each) });
  }, { signal });
}
