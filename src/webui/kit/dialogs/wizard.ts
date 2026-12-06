/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * wizard.ts: The controller every stepped wizard modal runs on: its step, its step markers, its navigation with validation, its error and its open and close,
 * and the one writer of the error sentence a dialog shows on the shell's error line.
 */

import { DIALOG_CLOSE_CLASS, WIZARD_ROLE_ATTRIBUTE, WIZARD_STEP_ATTRIBUTE, WIZARD_STEP_CLASS, wizardStepsId } from "../../../routes/kit/components.shared.ts";
import { attributeOf, pageElement, placeMarkup } from "../dom.ts";
import type { DialogOpenOptions } from "./modal.ts";
import type { Markup } from "../../../utils/rules/markup.shared.ts";
import type { Nullable } from "../../../types/common.shared.ts";
import type { WizardRole } from "../../../routes/kit/components.shared.ts";
import { announce } from "../announce.ts";
import { askDiscardChanges } from "./question.ts";
import { modalDialog } from "./modal.ts";
import { ownEntry } from "../../../utils/rules/plainObject.shared.ts";

/* Each wizard provides its own rendering and validation, and the controller keeps the step and the highest step visited, draws the step markers, validates before
 * it advances, shows and speaks the step's error, and opens and closes the modal. The wizard's step count is not configured: the controller reads it, each time it
 * needs one, from the step markers generateWizardModal rendered from the wizard's steps into the steps container, and a modal that renders no steps has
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

  // The steps container's id, the one wizardStepsId reads from the modal's id when absent, as the shell renders it.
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
export interface WizardOpenOptions extends Pick<DialogOpenOptions, "opener"> {

  readonly highestStep?: number;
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
 * Writes a dialog's error sentence on its error line, the line a dialog shows its refusal or its failure on. The sentence becomes the line's text, an empty one
 * hides the line, and any other shows it and is then spoken on the line at high priority, so a person who cannot see the dialog hears why it went no further.
 * A clearing says nothing.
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
  const stepsContainerId = options.stepsId ?? wizardStepsId(options.modalId);

  // The step markers the modal renders, none when it has no steps container.
  const renderedSteps = (): HTMLButtonElement[] => Array.from(document.getElementById(stepsContainerId)?.querySelectorAll("." + WIZARD_STEP_CLASS) ?? [])
    .filter((step) => step instanceof HTMLButtonElement);

  /* Draw the step markers: each marker's classes, and its press as a property set at each render. Each marker is a button, disabled unless it is clickable, so the
   * current step and any not yet visited stay out of the tab order and take no press, and the current one alone says it is the current step.
   */
  const updateStepIndicator = (): void => {

    for(const step of renderedSteps()) {

      const stepNum = Number.parseInt(attributeOf(step, WIZARD_STEP_ATTRIBUTE), 10);
      const clickable = (stepNum !== currentStep) && (stepNum <= highestStep);

      step.classList.toggle("active", stepNum === currentStep);
      step.classList.toggle("clickable", clickable);
      step.classList.toggle("completed", stepNum < currentStep);

      if(stepNum === currentStep) {

        step.setAttribute("aria-current", "step");
      } else {

        step.removeAttribute("aria-current");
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

  // What a press of each navigation role runs. Every role the shell's buttons can carry is a key here, so a role the shell gains does not compile until the
  // controller runs something for it.
  const presses: Readonly<Record<WizardRole, () => void>> = {

    back: (): void => {

      controller.back();
    },

    close: (): void => {

      controller.close();
    },

    next: (): void => {

      void controller.next();
    }
  };

  // The Back, Next and close buttons, each tagged with its role, wired once to the controller, which the modal's markup cannot name. A button naming no role
  // the controller runs takes no press.
  for(const button of modal.querySelectorAll("[" + WIZARD_ROLE_ATTRIBUTE + "]")) {

    const press = ownEntry(presses, attributeOf(button, WIZARD_ROLE_ATTRIBUTE));

    if(press) {

      button.addEventListener("click", press, { signal: options.signal });
    }
  }

  // Close the wizard from its X, at once while it holds nothing its close would lose, and on Discard alone while it does.
  const closeFromX = async (): Promise<void> => {

    const sentence = options.unsavedSentence?.() ?? null;

    if((sentence === null) || await askDiscardChanges(modal, sentence).answer) {

      controller.close();
    }
  };

  modal.querySelector("." + DIALOG_CLOSE_CLASS)?.addEventListener("click", () => {

    void closeFromX();
  }, { signal: options.signal });

  return controller;
}
