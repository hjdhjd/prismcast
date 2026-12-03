/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * wizard.ts: The controller every stepped wizard modal runs on: its step, its step markers, its navigation with validation, its error and its open and close,
 * and the one writer of the error sentence a dialog shows on the shell's error line.
 */
import { attributeOf, pageElement, placeMarkup } from "./dom.ts";
import type { Markup } from "../../utils/markup.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { announce } from "./announce.ts";
import { askDiscardChanges } from "./question.ts";
import { modalDialog } from "./modal.ts";

/* Each wizard provides its own rendering and validation, and the controller keeps the step and the highest step visited, draws the step markers, validates before
 * it advances, shows and speaks the step's error, and opens and closes the modal. The wizard's step count is not configured: the controller reads it, each time it
 * needs one, from the .wizard-step markers generateWizardModal rendered from the wizard's steps into the steps container, and a modal that renders no steps has
 * none. The controller answers the count to its wizard too, so a wizard names its last step by the steps the server rendered.
 *
 * A step marker's press is its onclick property, set at each render, because the marker stays on the page while its step changes and a listener added at each
 * render would stack one more each time. The Back, Next and close buttons are wired once, as the controller is created, under the page's signal, since the modal
 * the server renders lives as long as the page.
 *
 * The X, which the dialog's Escape presses, is the close a stray press or key reaches, so a wizard holding work its close would lose asks Discard Changes? first,
 * as the channel editor does, and closes on Discard alone, Keep Editing leaving it open. Its Cancel says what it does, so it closes at once, as a save that lands
 * does.
 */

/**
 * A step's validation: an error sentence, or the empty string when the step may advance, at once or once the step's own work, a save among them, settles.
 */
export type WizardValidation = Promise<string> | string;

/**
 * What a wizard hands its controller.
 */
export interface WizardOptions {

  // The error display's id, none for a modal without validation.
  readonly errorId?: string;

  // Whether going back to a step forgets every step after it, for a wizard whose later steps depend on what an earlier one chose, so a later step's marker is
  // pressable again only once next() reaches that step anew.
  readonly forgetsOnBack?: boolean;

  // The modal's id, a modal the server always renders, which the controller reads once as it is created.
  readonly modalId: string;

  // Called as the wizard closes, before the modal hides.
  readonly onClose?: () => void;

  // Draws a step into the content.
  readonly onRender: (step: number) => void;

  // Validates a step before the wizard advances from it.
  readonly onValidate: (step: number) => WizardValidation;

  // The page's signal, which owns the Back, Next and close buttons' listeners.
  readonly signal: AbortSignal;

  // The steps container's id, the modal's id with -steps when absent.
  readonly stepsId?: string;

  // The title's id, for a wizard that changes its title.
  readonly titleId?: string;

  // Reads the sentence Discard Changes? asks with while the wizard holds work its close would lose, or null while it holds none, which its X and its Escape read
  // before they close it. A wizard whose close loses nothing has none.
  readonly unsavedSentence?: () => Nullable<string>;
}

/**
 * How a wizard opens: the step it opens at, the highest step it counts as visited, the control its close gives the focus back to, and its title.
 */
export interface WizardOpenOptions {

  readonly highestStep?: number;
  readonly opener?: HTMLElement;
  readonly step?: number;
  readonly title?: string;
}

/**
 * A wizard's controller, over the state its wizard keeps.
 */
export interface WizardController<State extends object> {

  // What the wizard keeps of its own while it is open, each field absent until the wizard writes it, so the close clears it to none.
  state: Partial<State>;

  back(): void;
  close(): void;
  getStep(): number;
  getStepCount(): number;
  goToStep(step: number): Promise<boolean>;
  hide(id: string): void;
  next(): Promise<boolean>;
  open(options?: WizardOpenOptions): void;
  setError(message: string): void;
  setTitle(markup: Markup): void;
  show(id: string): void;
}

/**
 * Writes a dialog's error sentence on its error line, the wizard shell's line a wizard, Set Your Service Order and Tag Manager each show their refusal on. The
 * sentence becomes the line's text, an empty one hides the line, and any other shows it and is then spoken on the line at high priority, so a person who cannot
 * see the dialog hears why it went no further. A clearing says nothing.
 * @param line - The error line.
 * @param sentence - The sentence, or the empty string to clear the line.
 */
export function showErrorSentence(line: HTMLElement, sentence: string): void {

  line.textContent = sentence;
  line.hidden = !sentence;

  if(sentence) {

    announce(line, { priority: "high", words: sentence });
  }
}

/**
 * Creates a stepped wizard's controller and wires its modal's Back, Next and close buttons to it.
 * @param options - The wizard.
 * @returns The controller.
 * @throws An Error naming the modal when the page holds none under its id.
 */
export function createWizardController<State extends object>(options: WizardOptions): WizardController<State> {

  let currentStep = 1;
  let highestStep = 1;

  const modal = pageElement("#" + options.modalId, HTMLDialogElement);
  const stepsContainerId = options.stepsId ?? (options.modalId + "-steps");

  // The step markers the modal renders, none when it has no steps container.
  const renderedSteps = (): HTMLButtonElement[] => Array.from(document.getElementById(stepsContainerId)?.querySelectorAll(".wizard-step") ?? [])
    .filter((step) => step instanceof HTMLButtonElement);

  /* Draw the step markers: each marker's classes, and its press as a property set at each render. Each marker is a button, disabled unless it is clickable, so the
   * current step and any not yet visited stay out of the tab order and take no press, and the current one alone says it is the current step.
   */
  const updateStepIndicator = (): void => {

    for(const step of renderedSteps()) {

      const stepNum = parseInt(attributeOf(step, "data-step"), 10);
      const clickable = (stepNum !== currentStep) && (stepNum <= highestStep);

      step.classList.remove("active", "completed", "clickable");

      if(stepNum < currentStep) {

        step.classList.add("completed");
      }

      if(stepNum === currentStep) {

        step.classList.add("active");
        step.setAttribute("aria-current", "step");
      } else {

        step.removeAttribute("aria-current");
      }

      if(clickable) {

        step.classList.add("clickable");
      }

      step.disabled = !clickable;
      step.onclick = (): void => {

        void controller.goToStep(stepNum);
      };
    }
  };

  // Render the current step: the error cleared, the markers drawn, then the wizard's own drawing. The step drawn can take the focus away from the control that
  // held it, a pressed marker turning current or a Back or Next the step hides, so the modal then places a lost focus on the step.
  const render = (): void => {

    controller.setError("");
    updateStepIndicator();
    options.onRender(currentStep);
    modalDialog.focusContent(modal);
  };

  // Advance to a step, once its validation has passed.
  const advance = (target: number): void => {

    currentStep = target;

    if(currentStep > highestStep) {

      highestStep = currentStep;
    }

    render();
  };

  // Return to an earlier step. A wizard that forgets on back lowers its highest visited step to the one returned to.
  const retreat = (target: number): void => {

    currentStep = target;

    if(options.forgetsOnBack) {

      highestStep = target;
    }

    render();
  };

  // Validate the current step and advance to a step when it passes, sync or async alike, so a caller always awaits one promise, which resolves to whether the
  // wizard advanced.
  const validateAndAdvance = async (target: number): Promise<boolean> => {

    try {

      const error = await options.onValidate(currentStep);

      if(error) {

        controller.setError(error);

        return false;
      }

      advance(target);

      return true;
    } catch(error) {

      // eslint-disable-next-line no-console -- The wizard shows the user its own sentence, so the console alone carries what threw.
      console.error("Wizard validation threw an unexpected error.", error);
      controller.setError("Validation failed.");

      return false;
    }
  };

  const controller: WizardController<State> = {

    back(): void {

      if(currentStep > 1) {

        retreat(currentStep - 1);
      }
    },

    // Close the modal: the wizard's own close first, then the modal hides and the state clears.
    close(): void {

      options.onClose?.();
      modalDialog.close(modal);
      controller.state = {};
    },

    getStep(): number {

      return currentStep;
    },

    // The step count, one for each marker the server rendered from the wizard's steps, so the count is the wizard's last step.
    getStepCount(): number {

      return renderedSteps().length;
    },

    // Go to a step by its marker. Going back is always allowed to a visited step, and going forward validates the current step and reaches only a visited step,
    // resolving to whether the wizard advanced, which a step back or a step the marker cannot reach never does.
    async goToStep(step: number): Promise<boolean> {

      if((step === currentStep) || (step > highestStep)) {

        return false;
      }

      if(step > currentStep) {

        return validateAndAdvance(step);
      }

      retreat(step);

      return false;
    },

    hide(id: string): void {

      const element = document.getElementById(id);

      if(element) {

        element.hidden = true;
      }
    },

    // Step forward one step once the current step validates, resolving to whether the wizard advanced. The last step has nowhere to go.
    async next(): Promise<boolean> {

      if(currentStep >= controller.getStepCount()) {

        return true;
      }

      return validateAndAdvance(currentStep + 1);
    },

    // Render and open the modal, in that order, so the first focus lands on rendered content.
    open(openOptions?: WizardOpenOptions): void {

      // eslint-disable-next-line @typescript-eslint/prefer-nullish-coalescing -- Steps count from one, so a step of zero opens at the first as an absent one does.
      currentStep = openOptions?.step || 1;
      // eslint-disable-next-line @typescript-eslint/prefer-nullish-coalescing -- Steps count from one, so a highest step of zero counts the open step alone.
      highestStep = openOptions?.highestStep || currentStep;

      if(openOptions?.title && options.titleId) {

        const title = document.getElementById(options.titleId);

        if(title) {

          title.textContent = openOptions.title;
        }
      }

      render();
      modalDialog.open(modal, { opener: openOptions?.opener });
    },

    setError(message: string): void {

      if(!options.errorId) {

        return;
      }

      const error = document.getElementById(options.errorId);

      if(error) {

        showErrorSentence(error, message);
      }
    },

    setTitle(markup: Markup): void {

      if(!options.titleId) {

        return;
      }

      const title = document.getElementById(options.titleId);

      if(title) {

        placeMarkup(title, markup);
      }
    },

    show(id: string): void {

      const element = document.getElementById(id);

      if(element) {

        element.hidden = false;
      }
    },

    state: {}
  };

  // The Back, Next and close buttons, each tagged with its role, and the X, each wired once to the controller, which the modal's markup cannot name.
  for(const button of modal.querySelectorAll("[data-wizard-role]")) {

    const role = attributeOf(button, "data-wizard-role");

    button.addEventListener("click", () => {

      switch(role) {

        case "back": {

          controller.back();

          break;
        }

        case "close": {

          controller.close();

          break;
        }

        case "next": {

          void controller.next();

          break;
        }

        default: {

          break;
        }
      }
    }, { signal: options.signal });
  }

  // Close the wizard from its X, at once while it holds nothing its close would lose, and on Discard alone while it does.
  const closeFromX = async (): Promise<void> => {

    const sentence = options.unsavedSentence?.() ?? null;

    if((sentence === null) || await askDiscardChanges(modal, sentence).answer) {

      controller.close();
    }
  };

  modal.querySelector(".wizard-close")?.addEventListener("click", () => {

    void closeFromX();
  }, { signal: options.signal });

  return controller;
}
