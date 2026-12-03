/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * heightProperty.ts: The one measure of an element's height kept in the custom property a rule reads: a form's foot, the bar of its acts that floats over its
 * controls, which the box that scrolls the form keeps clear as it scrolls a control into view, and the page's bar, which the channel table's heading cells
 * stick under.
 */

/**
 * Where an element's measured height is kept and under which name, what ends the measure, and whether the measure writes the height as it starts.
 */
export interface HeightPropertyOptions {

  // The element the height is written on, whose descendants inherit it.
  readonly holder: HTMLElement;

  // The custom property the height is written in.
  readonly property: string;

  // The signal whose abort ends the measure.
  readonly signal: AbortSignal;

  // Whether the measure writes the height as it starts, which a form placed and focused in the task that starts its measure asks for. Absent, the observer's
  // first observation writes it.
  readonly writeAtStart?: boolean;
}

/**
 * Keeps an element's measured height in a custom property on the holder whose descendants inherit it, so a rule that keeps clear of the element or stands under
 * it reads its height however it wraps: a count it shows, a narrower window, a rotation or a larger text size. No style rule can read another element's height,
 * so one observer watches the element, and each observation writes the element's border-box height as the layout gives it, unrounded, since a sticky offset a
 * fraction of a pixel short of the element it stands under leaves a gap. An observer's first observation comes after the task that starts it and before the next
 * paint, so a form placed and focused in one task would read the fallback where its own foot's height belongs: that caller asks for the start write, which
 * writes the height once as the measure starts, where the element stands in the document with a height, through the same write. Reading the height forces a
 * layout in the task, so a caller that places no focus there leaves the start write out, and its first observation writes the height before anything reads it.
 * The observer ends itself, disconnecting once, at the first observation that finds the element out of the document, which an element that leaves the page makes
 * as its size goes to nothing, and at the signal's abort, so no place an element leaves the page needs a call to end it. An element hidden in the document
 * keeps its observer, since it can show again.
 * @param element - The element measured.
 * @param options - The holder the height is written on, the property it is written in, the signal that ends the measure, and whether the measure writes the
 * height as it starts.
 */
export function keepHeightProperty(element: HTMLElement, { holder, property, signal, writeAtStart = false }: HeightPropertyOptions): void {

  const write = (height: number): void => {

    holder.style.setProperty(property, String(height) + "px");
  };

  const end = (): void => {

    observer.disconnect();
    signal.removeEventListener("abort", end);
  };

  const observer = new ResizeObserver(() => {

    if(!element.isConnected) {

      end();

      return;
    }

    write(element.getBoundingClientRect().height);
  });

  // An element out of the document or hidden in it has no height, and the observer writes its height once it has one.
  if(writeAtStart) {

    const height = element.getBoundingClientRect().height;

    if(height > 0) {

      write(height);
    }
  }

  signal.addEventListener("abort", end, { once: true });
  observer.observe(element);
}
