/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * footHeight.ts: The one measure of a form's foot, the bar of its acts that floats over its controls, kept in the custom property its focus rule reads.
 */
import { FOOT_HEIGHT_PROPERTY } from "../../routes/config/vocabulary.shared.ts";

/**
 * Where a foot's measured height is kept, what ends the measure, and whether the measure writes the height as it starts.
 */
export interface FootHeightOptions {

  // The element the height is written on, whose controls inherit it.
  readonly holder: HTMLElement;

  // The signal whose abort ends the measure.
  readonly signal: AbortSignal;

  // Whether the measure writes the height as it starts, which a form placed and focused in the task that starts its measure asks for. Absent, the observer's
  // first observation writes it.
  readonly writeAtStart?: boolean;
}

/**
 * Keeps a foot's measured height in the custom property its focus rule reads, on the holder whose controls inherit it, so a control the keys reach stands clear
 * of the foot however the foot wraps: a count it shows, a narrower window, a rotation or a larger text size. No style rule can read another element's height,
 * so one observer watches the foot, and each observation writes the foot's border-box height. An observer's first observation comes after the task that starts
 * it and before the next paint, so a form placed and focused in one task would read the fallback where its own foot's height belongs: that caller asks for the
 * start write, which writes the height once as the measure starts, where the foot stands in the document with a height, through the same write. Reading the
 * height forces a layout in the task, so a caller whose form takes no focus there leaves the start write out, and its first observation writes the height before
 * anything reads it. The observer ends itself, disconnecting once, at the first observation that finds the foot out of the document, which a foot that leaves
 * the page with its form makes as its size goes to nothing, and at the signal's abort, so no place a foot leaves the page needs a call to end it. A foot hidden
 * in the document keeps its observer, since it can show again.
 * @param foot - The foot.
 * @param options - The holder the height is written on, the signal that ends the measure, and whether the measure writes the height as it starts.
 */
export function keepFootHeight(foot: HTMLElement, { holder, signal, writeAtStart = false }: FootHeightOptions): void {

  const write = (): void => {

    holder.style.setProperty(FOOT_HEIGHT_PROPERTY, String(foot.offsetHeight) + "px");
  };

  const end = (): void => {

    observer.disconnect();
    signal.removeEventListener("abort", end);
  };

  const observer = new ResizeObserver(() => {

    if(!foot.isConnected) {

      end();

      return;
    }

    write();
  });

  // A foot out of the document or hidden in it has no height, and the observer writes its height once it has one.
  if(writeAtStart && (foot.offsetHeight > 0)) {

    write();
  }

  signal.addEventListener("abort", end, { once: true });
  observer.observe(foot);
}
