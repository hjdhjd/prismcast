/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * serviceList.ts: The ranked service list every surface that ranks services reads, and the anchor toggle's tooltip on every surface that renders one.
 */
import { ancestorOf, attributeOf, elementIn } from "./dom.ts";
import { announceRowMove, createRowReorder, writeRowRanks } from "./rowReorder.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import { CHANNEL_WEBSITE_TAG } from "../../config/services.shared.ts";
import { ENGLISH_COLLATION } from "../../utils/collation.shared.ts";
import { registerAction } from "./actionRegistry.ts";

/* The server composes the rows, and this moves the row nodes between the ranked list and Other Services, where a stylesheet rule hides what only a ranked row
 * shows, so a surface that saves by itself and one that saves on a button differ by the onChange they pass, which is told what changed, a move or a check, and the
 * tags the ranked list reads after it. A surface that waits for a hold passes onHold as well, which goes to the reorder control. Every read goes through the root,
 * which outlives a panel the server replaces.
 */

/**
 * What changed in a service list: a row moved within the ranked list, or a box moved a row across the lists.
 */
export type ServiceListChange = "check" | "move";

/**
 * What a surface hands its service list.
 */
export interface ServiceListOptions {

  // Told what changed and the tags the ranked list reads after it.
  readonly onChange: (change: ServiceListChange, order: string[]) => void;

  // Told true as a hold starts and false as it ends, for a surface that waits for a hold before it places anything.
  readonly onHold?: (holding: boolean) => void;

  // The page's signal, which owns the reorder control's listeners on the root.
  readonly signal: AbortSignal;
}

/**
 * A surface's service list.
 */
export interface ServiceList {

  // The tags the ranked list reads, in its order.
  readonly order: () => string[];

  // The root every read goes through.
  readonly root: HTMLElement;

  // Shows a whole list, for a surface that opens on one the page holds.
  readonly show: (tags: readonly string[]) => void;

  // Moves a row across the lists as its box changes.
  readonly toggle: (box: HTMLInputElement) => void;
}

// Every service list the page holds, which the row toggle's one action finds a box's list among.
const serviceLists: ServiceList[] = [];

/**
 * Creates a surface's service list over its root.
 * @param root - The root, which outlives a panel the server replaces.
 * @param options - What a change does.
 * @returns The list.
 */
export function createServiceList(root: HTMLElement, { onChange, onHold, signal }: ServiceListOptions): ServiceList {

  const ranked = (): HTMLElement => elementIn(root, ".service-list-ranked", HTMLElement);
  const rankedRows = (): HTMLElement[] => Array.from(ranked().children).filter((row) => row instanceof HTMLElement);
  const order = (): string[] => rankedRows().map((row) => attributeOf(row, "data-tag"));

  // Number the ranked rows, and hold the grips of the rows out of the list disabled, where the stylesheet hides them.
  const renumber = (): void => {

    const rows = rankedRows();

    writeRowRanks(rows);

    for(const row of rows) {

      elementIn(row, ".service-grip", HTMLButtonElement).disabled = false;
    }

    for(const grip of root.querySelectorAll(".service-list-other .service-grip")) {

      if(grip instanceof HTMLButtonElement) {

        grip.disabled = true;
      }
    }
  };

  const announce = (row: HTMLElement): void => {

    announceRowMove({ name: attributeOf(row, "data-name"), row, rows: rankedRows(), status: elementIn(root, ".service-list-status", HTMLElement) });
  };

  createRowReorder(root, {

    onHold,
    onMove: (row) => {

      renumber();
      announce(row);
      onChange("move", order());
    },
    rowsOf: rankedRows,
    signal
  });

  // Put a row at its name's place in Other Services, under the English collation the server orders that list by.
  const placeInOther = (row: HTMLElement): void => {

    const other = elementIn(root, ".service-list-other", HTMLElement);
    const name = attributeOf(row, "data-name");
    const next = Array.from(other.children).find((sibling) => (sibling !== row) && (ENGLISH_COLLATION.compare(attributeOf(sibling, "data-name"), name) > 0));

    other.insertBefore(row, next ?? null);
  };

  // Move a row across the lists as its box changes: a checked row to the bottom of the list, an unchecked one to its name's place in Other Services. Moving a node
  // takes the focus out of it, so the box takes the focus back.
  const toggle = (box: HTMLInputElement): void => {

    const row = ancestorOf(box, ".service-row", HTMLElement);

    if(box.checked) {

      ranked().append(row);
    } else {

      placeInOther(row);
    }

    box.focus();
    renumber();

    if(box.checked) {

      announce(row);
    }

    onChange("check", order());
  };

  // Show a whole list, for a surface that opens on one the page holds: each tag's row ranked in the tags' order with its box checked, and every other row
  // unchecked in Other Services. Channel Website always ranks, first when the tags leave it out, as the server's render ranks it. Nothing calls onChange, because
  // the user changed nothing.
  const show = (tags: readonly string[]): void => {

    const shown = tags.includes(CHANNEL_WEBSITE_TAG) ? tags : [ CHANNEL_WEBSITE_TAG, ...tags ];
    const rows = Array.from(root.querySelectorAll(".service-row")).filter((row) => row instanceof HTMLElement);

    for(const row of rows) {

      const listed = shown.includes(attributeOf(row, "data-tag"));

      elementIn(row, "[data-service-control=\"box\"]", HTMLInputElement).checked = listed;

      if(!listed) {

        placeInOther(row);
      }
    }

    for(const tag of shown) {

      const row = rows.find((candidate) => attributeOf(candidate, "data-tag") === tag);

      if(row) {

        ranked().append(row);
      }
    }

    renumber();
  };

  const list: ServiceList = { order, root, show, toggle };

  serviceLists.push(list);

  return list;
}

/**
 * Writes the anchor toggle's tooltip: the label its box's state shows, read from the toggle's own label spans, so the tooltip reads the name the stylesheet gives
 * the box and its words live in the server's render alone. The server renders each toggle with the tooltip of the state it renders, a press on any toggle
 * reaches this through its change event whatever action the box runs, and a feature that sets a box with no event, as the channel editor's Reset does, calls this
 * itself.
 * @param box - The toggle's box.
 */
export function writeAnchorTooltip(box: HTMLInputElement): void {

  const toggle = ancestorOf(box, ".anchor-toggle", HTMLElement);

  toggle.title = elementIn(toggle, box.checked ? ".anchor-label-anchored" : ".anchor-label-released", HTMLElement).textContent;
}

/**
 * Starts the service lists: the one action a row's box runs, which finds the box's list among every list the page holds, and the anchor tooltip each toggle's
 * change writes.
 * @param signal - The page's signal, which owns the change listener.
 */
export function startServiceLists(signal: AbortSignal): void {

  registerAction(ACTIONS.toggleServiceRow, (target) => {

    if(target instanceof HTMLInputElement) {

      serviceLists.find((list) => list.root.contains(target))?.toggle(target);
    }
  });

  document.addEventListener("change", (event) => {

    if((event.target instanceof HTMLInputElement) && event.target.matches(".anchor-box")) {

      writeAnchorTooltip(event.target);
    }
  }, { signal });
}
