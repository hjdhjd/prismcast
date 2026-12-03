/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * setup.ts: The Service Setup wizard: the services a user has, ranked in a list and saved, a login to each in turn, and a summary that finishes the setup.
 */
import { applySavedServiceOrder, queueServicesSave, readSavedServiceOrder } from "../services/saveQueue.ts";
import { attributeOf, pageElement, placeMarkup } from "../kit/dom.ts";
import { escapeHtml, html } from "../../utils/markup.shared.ts";
import { extractErrorMessage, postJson, readAnswer } from "../kit/answers.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import type { Answer } from "../kit/answers.ts";
import { CHANNEL_WEBSITE_TAG } from "../../config/services.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import type { ServiceList } from "../kit/serviceList.ts";
import type { ServiceOrderSave } from "../../routes/config/channels/endpoints/service.shared.ts";
import type { SetupService } from "../../routes/config/channels/table.shared.ts";
import type { WizardController } from "../kit/wizard.ts";
import { channelTable } from "../kit/channelTable.ts";
import { createServiceList } from "../kit/serviceList.ts";
import { createWizardController } from "../kit/wizard.ts";
import { formatNewStreamsWarning } from "../../routes/root/loginVocabulary.shared.ts";
import { modalDialog } from "../kit/modal.ts";
import { plural } from "../kit/words.ts";
import { readPageData } from "../kit/pageData.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { showToast } from "../kit/toast.ts";

/* The wizard's list saves nothing until its first step's Next, which saves the whole list through the Services tab's save queue, behind any list the Services tab
 * still holds, so that list never lands after this one. An open a user asks for shows the saved list, so running the wizard again shows the list in its order and
 * a close that saved nothing leaves no trace on the next open, and with no list saved the rows the server offered stand in. A first visit opens the wizard as the
 * page loads, ahead of the Services tab's start-up, so that open shows the offered rows, whatever list is saved.
 *
 * The login step walks the list less Channel Website, which has no login, one service at a time, each prompt drawn outside the controller's render.
 */

/**
 * What the Setup Wizard keeps while it is open: the services the list saved, less Channel Website, and the place of the service the login step shows.
 */
interface SetupState {

  // The place in the services of the one the login step shows.
  authIndex: number;

  // The services the first step saved, less Channel Website.
  selectedServices: readonly string[];
}

// The warning the login step shows while it waits: the login box's sentence for the buttons that end login mode here, so both state the same rule in the same words.
const LOGIN_STEP_WARNING = formatNewStreamsWarning([ "Done", "Skip" ]);

// The services the login step names, as the page's data block carries them, read as the wizard starts.
let setupServices: readonly SetupService[] = [];

// The wizard's list and the rows as the server offered them, once the wizard has started.
let setupList: Nullable<ServiceList> = null;
let setupOffered: readonly string[] = [];

// The wizard's controller, once the wizard has started.
let setupWizard: Nullable<WizardController<SetupState>> = null;

/**
 * Reads the wizard's controller.
 * @returns The controller.
 * @throws An Error when the wizard has not started.
 */
function wizard(): WizardController<SetupState> {

  if(!setupWizard) {

    throw new Error("The Setup Wizard has not started.");
  }

  return setupWizard;
}

/**
 * Reads the wizard's list.
 * @returns The list.
 * @throws An Error when the wizard has not started.
 */
function list(): ServiceList {

  if(!setupList) {

    throw new Error("The Setup Wizard has not started.");
  }

  return setupList;
}

/**
 * Reads whether the wizard's state is whole. Each open writes it whole, so a state holding its services holds every field.
 * @param state - The controller's state.
 * @returns Whether the state is whole.
 */
function isWhole(state: Partial<SetupState>): state is SetupState {

  return state.selectedServices !== undefined;
}

/**
 * Reads the open wizard's state.
 * @returns The state.
 * @throws An Error when the wizard holds no state, as when it is closed.
 */
function openState(): SetupState {

  const { state } = wizard();

  if(!isWhole(state)) {

    throw new Error("The Setup Wizard holds no state while it is closed.");
  }

  return state;
}

/**
 * Reads the service the login step shows, with its name, the service's own tag standing in for a service the data block does not name.
 * @returns The service's tag, its entry in the data block, and its name.
 * @throws An Error when the login step has no service at its place.
 */
function currentService(): { label: string; service: SetupService | undefined; slug: string } {

  const { authIndex, selectedServices } = openState();
  const slug = selectedServices[authIndex];

  if(slug === undefined) {

    throw new Error("The Setup Wizard's login step holds no service at " + String(authIndex) + ".");
  }

  const service = setupServices.find((each) => each.tag === slug);

  return { label: service ? service.displayName : slug, service, slug };
}

/**
 * Tells the server the login in the browser is done, which ends login mode there.
 */
function sendAuthDone(): void {

  fetch("/auth/done", { method: "POST" }).catch((error: unknown) => {

    // eslint-disable-next-line no-console -- The wizard moves on either way, so the console alone says the server was not told.
    console.warn("Auth done notification failed.", error);
  });
}

/**
 * Draws a step of the wizard into its content, with the navigation each step shows, the list standing beside the content on the first step alone.
 * @param step - The step.
 */
function renderSetupStep(step: number): void {

  const controller = wizard();
  const content = pageElement("#setup-content", HTMLElement);

  for(const [ id, shown ] of [ [ "setup-back", step > 1 ], [ "setup-next", step < 3 ], [ "setup-skip", step < 3 ], [ "setup-finish", step === 3 ] ] as const) {

    if(shown) {

      controller.show(id);
    } else {

      controller.hide(id);
    }
  }

  list().root.hidden = step !== 1;

  switch(step) {

    case 1: {

      placeMarkup(content, html("<p class=\"wizard-hint\">Check the streaming services you have and put them in the order you want. PrismCast tunes each channel ",
        "from the first one that carries it.</p>"));

      break;
    }

    case 2: {

      const { authIndex, selectedServices } = openState();

      placeMarkup(content, html("<p class=\"wizard-hint\">Log in to each service in the Chrome browser window. PrismCast uses your login session to access live ",
        "streams.</p><div class=\"wizard-step-centered\"><p class=\"wizard-step-provider-name\">", escapeHtml(currentService().label), "</p>",
        "<p class=\"wizard-step-provider-count\">Service ", authIndex + 1, " of ", selectedServices.length, "</p>",
        "<button type=\"button\" class=\"btn btn-primary\" data-click-action=\"", ACTIONS.authStart, "\">Log in</button> ",
        "<button type=\"button\" class=\"btn btn-secondary\" data-click-action=\"", ACTIONS.authSkip, "\">Skip</button></div>"));

      break;
    }

    case 3: {

      placeMarkup(content, html("<p class=\"wizard-hint\">Your services are ready. Click Finish to complete setup. You can browse and manage channels anytime using ",
        "the Browse Service Channels button.</p><div class=\"wizard-step-centered\"><p class=\"wizard-step-summary\">Selected ",
        escapeHtml(plural(openState().selectedServices.length, "service")), ".</p></div>"));

      break;
    }

    default: {

      content.replaceChildren();
    }
  }
}

/**
 * Validates a step before the wizard advances from it. The first needs a service besides Channel Website, which is always on the list, and saves the whole list.
 * A save that does not go through, refused, failed or discarded behind an earlier failure, resolves to its reason, so the wizard stays and shows it. A save the
 * page going sent resolves to none, so the wizard moves on, the list having gone on the page's last request. Every later step passes.
 * @param step - The step.
 * @returns The step's error sentence, or the empty string when it may advance.
 */
async function validateSetupStep(step: number): Promise<string> {

  if(step !== 1) {

    return "";
  }

  const services = list().order();
  const selected = services.filter((tag) => tag !== CHANNEL_WEBSITE_TAG);

  if(selected.length === 0) {

    return "Select at least one service.";
  }

  const controller = wizard();

  controller.state.selectedServices = selected;
  controller.state.authIndex = 0;

  let reason = "";

  await queueServicesSave<ServiceOrderSave>({

    fail: (error) => {

      // eslint-disable-next-line no-console -- The wizard says the save failed, so the console alone carries why.
      console.error("Service list save failed.", error);
      reason = "Failed to save your services.";
    },

    // The step's save is the service list's save, so one that lands shows its list in the link, the rows and the Services tab, and applies the counts it answers
    // with, as the Services tab's own save does, whichever way the wizard is left afterward.
    land: (answer) => {

      if(answer.persistenceWarning) {

        showToast(answer.persistenceWarning, { type: "warning" });
      }

      applySavedServiceOrder(answer);
    },
    post: async (options) => postJson<ServiceOrderSave>("/config/service-order", { services }, options),
    refuse: (answer) => {

      reason = extractErrorMessage(answer, "Failed to save your services.");
    },
    savesList: true
  });

  return reason;
}

/**
 * Advances the login step to the next service, or to the summary past the last. The next service's prompt draws outside the controller's render, so it places the
 * focus the pressed Done, Skip or Log in took with it, as the controller's render does.
 */
function setupAdvanceAuth(): void {

  const controller = wizard();
  const state = openState();

  state.authIndex++;

  if(state.authIndex >= state.selectedServices.length) {

    void controller.next();

    return;
  }

  renderSetupStep(controller.getStep());
  modalDialog.focusContent(pageElement("#setup-modal", HTMLElement));
}

/**
 * Draws the login step's wait while the user logs in in Chrome, with Done and Skip, in the place of the Log in that held the focus, so it places that focus on
 * its Done.
 */
function renderSetupAuthWaiting(): void {

  placeMarkup(pageElement("#setup-content", HTMLElement), html("<div class=\"wizard-spinner\">Finish logging in to ", escapeHtml(currentService().label),
    " in the Chrome browser window...</div><div class=\"wizard-step-centered-compact\"><p class=\"wizard-hint\">", escapeHtml(LOGIN_STEP_WARNING), "</p>",
    "<button type=\"button\" class=\"btn btn-primary\" data-click-action=\"", ACTIONS.authDone, "\">Done</button> ",
    "<button type=\"button\" class=\"btn btn-secondary\" data-click-action=\"", ACTIONS.authSkip, "\">Skip</button></div>"));
  modalDialog.focusContent(pageElement("#setup-modal", HTMLElement));
}

/**
 * Starts the login to the service the login step shows: the browser opens, and the step waits. The request names the service alone, because the server chooses the
 * page each service's login opens, and a service with no domain is skipped without one.
 */
async function setupAuthService(): Promise<void> {

  const { service, slug } = currentService();

  if(!service?.domain) {

    setupAdvanceAuth();

    return;
  }

  try {

    const answer = await postJson("/auth/login", { service: slug });

    if(answer.success) {

      renderSetupAuthWaiting();

      return;
    }

    showToast("Could not start login: " + extractErrorMessage(answer, "Unknown error."), { type: "error" });
  } catch(error) {

    // eslint-disable-next-line no-console -- The toast says the login failed to start, so the console alone carries why.
    console.error("Login start request failed.", error);
    showToast("Could not start login.", { type: "error" });
  }
}

/**
 * Marks the setup completed on the server.
 * @returns The server's answer.
 */
async function markSetupCompleted(): Promise<Answer> {

  return readAnswer(await fetch("/config/channels/setup-completed", { headers: { "Content-Type": "application/json" }, method: "POST" }));
}

/**
 * Opens the wizard on its first step over a list of services.
 * @param services - The services the list shows, in order.
 * @param opener - The control the wizard's close gives the focus back to.
 */
function openWithList(services: readonly string[], opener?: HTMLElement): void {

  const controller = wizard();

  list().show(services);
  controller.state = { authIndex: 0, selectedServices: [] };
  controller.open({ opener });
}

/**
 * Opens the wizard on its first step, its list showing the saved list, or the rows the server offered with none saved.
 * @param opener - The control the wizard's close gives the focus back to.
 */
export function openSetupWizard(opener?: HTMLElement): void {

  const saved = readSavedServiceOrder();

  openWithList((saved.length > 0) ? saved : setupOffered, opener);
}

/**
 * Skips the setup: marks it completed and closes the wizard, then shows a warning the server answers with once the wizard has closed.
 */
export async function skipSetup(): Promise<void> {

  let answer: Nullable<Answer> = null;

  try {

    answer = await markSetupCompleted();
  } catch(error) {

    // eslint-disable-next-line no-console -- The wizard closes either way, so the console alone says the completion was not kept.
    console.warn("Setup completion failed to persist on skip.", error);
  }

  wizard().close();

  if(answer?.success && answer.persistenceWarning) {

    showToast(answer.persistenceWarning, { type: "warning" });
  }
}

/**
 * Finishes the setup: marks it completed, closes the wizard and applies the patch and the warning the server answers with.
 */
export async function finishSetup(): Promise<void> {

  try {

    const answer = await markSetupCompleted();

    wizard().close();

    if(!answer.success) {

      return;
    }

    if(answer.patch) {

      channelTable.applyPatch(answer.patch);
    }

    if(answer.persistenceWarning) {

      showToast(answer.persistenceWarning, { type: "warning" });
    }
  } catch(error) {

    // eslint-disable-next-line no-console -- The wizard closes either way, so the console alone says the request failed.
    console.error("Setup finish request failed.", error);
    wizard().close();
  }
}

/**
 * Starts the Setup Wizard: the services its data block carries, its list over the rows the server offered, its controller over its modal and the actions of its
 * buttons, and last, on a first visit, its open over the offered rows, so a start-up that fails opens nothing.
 * @param signal - The page's signal, which owns the list's and the wizard's listeners.
 */
export function startSetupWizard(signal: AbortSignal): void {

  setupServices = readPageData<readonly SetupService[]>("setup-services-data");
  setupList = createServiceList(pageElement("#setup-service-list", HTMLElement), { onChange: () => {

    // The list saves nothing as it changes, because its first step's Next saves it whole.
  }, signal });
  setupOffered = setupList.order();

  // A close on the login step tells the server the login is done, which ends login mode there.
  setupWizard = createWizardController<SetupState>({

    errorId: "setup-error",
    modalId: "setup-modal",
    onClose: () => {

      if(wizard().getStep() === 2) {

        sendAuthDone();
      }
    },
    onRender: renderSetupStep,
    onValidate: validateSetupStep,
    signal,
    stepsId: "setup-steps",
    titleId: "setup-title"
  });

  registerAction(ACTIONS.authDone, () => {

    sendAuthDone();
    setupAdvanceAuth();
  });

  registerAction(ACTIONS.authSkip, () => {

    sendAuthDone();
    setupAdvanceAuth();
  });

  registerAction(ACTIONS.authStart, () => {

    void setupAuthService();
  });

  registerAction(ACTIONS.finishSetup, () => {

    void finishSetup();
  });

  registerAction(ACTIONS.openSetupWizard, (target) => {

    openSetupWizard(target);
  });

  registerAction(ACTIONS.skipSetup, () => {

    void skipSetup();
  });

  if(attributeOf(pageElement("#setup-modal", HTMLElement), "data-setup-completed") === "false") {

    openWithList(setupOffered);
  }
}
