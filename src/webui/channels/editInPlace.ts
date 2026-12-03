/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * editInPlace.ts: The one edit-in-place controller the channel table's cell editor and a tag's rename in the Tag Manager run through: the input put in place of
 * what it edits, its focus and selection, its Enter, Escape and blur, its once-only send and close, and the focus its close hands on.
 */

/**
 * What an edit in place does at each of its ends, given by the caller that made and dressed its input.
 */
export interface EditInPlace {

  // Puts back what the input stood in for, told whether the input held the focus as it closed, so the caller hands the focus on only from a focused input.
  readonly close: (focused: boolean) => void;

  // Places the input where it stands in for what it edits.
  readonly open: (input: HTMLInputElement) => void;

  // Whether Escape's default is prevented, so a control around the input that answers an Escape no control prevented, a dialog's close above all, leaves it
  // to the edit.
  readonly preventEscape: boolean;

  // Sends a changed value, trimmed, with the edit's close, which the send calls once it is done with the input: on every outcome, or only on those that leave
  // the input standing.
  readonly send: (value: string, close: () => void) => Promise<void>;

  // The value the edit opens with, which the typed value is compared against, so an unchanged value closes with no send.
  readonly value: string;
}

/**
 * Starts an edit in place on an input its caller has made and dressed. The input takes the edit's value, stands in place of what it edits, and takes the focus
 * with its text selected. Enter, its default prevented, and the input's blur each send the trimmed value once, a second Enter or a blur after the first sending
 * nothing, and an unchanged value closes with no send. Escape marks the edit sent and closes it at once, even with a send in flight, so the blur a browser can
 * fire as the input leaves the page sends nothing. The close runs once at most, so a send's close after Escape's changes nothing.
 *
 * The handlers are the input's own onkeydown and onblur properties, which live and end with the input and read only the event's key and its preventDefault,
 * so a row can call them with a plain object as a key's press.
 * @param input - The input.
 * @param edit - What the edit does at each of its ends.
 */
export function startEditInPlace(input: HTMLInputElement, { close, open, preventEscape, send, value }: EditInPlace): void {

  let sent = false;
  let closed = false;

  const finish = (): void => {

    if(closed) {

      return;
    }

    closed = true;
    close(document.activeElement === input);
  };

  const submit = async (): Promise<void> => {

    if(sent) {

      return;
    }

    sent = true;

    const typed = input.value.trim();

    if(typed === value) {

      finish();

      return;
    }

    await send(typed, finish);
  };

  input.value = value;
  input.onkeydown = (event): void => {

    if(event.key === "Enter") {

      event.preventDefault();
      void submit();

      return;
    }

    if(event.key === "Escape") {

      if(preventEscape) {

        event.preventDefault();
      }

      sent = true;
      finish();
    }
  };

  input.onblur = (): void => {

    void submit();
  };

  open(input);
  input.focus();
  input.select();
}
