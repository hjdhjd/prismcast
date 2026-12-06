/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * saves.ts: The Services tab's controls that save as they change: the automatic-ranking switch, each service's anchor and each service's automatic login switch,
 * with the note a login switch opens. Each shows its own new state, so a save that lands says nothing more.
 */

import type { AutomaticLoginBody, AutomaticLoginSave, AutomaticRankingBody, AutomaticRankingSave, ServiceAnchorBody, ServiceAnchorSave }
  from "../../routes/config/channels/endpoints/service.shared.ts";
import { LOGIN_NOTE_OPEN_CLASS, SERVICE_CONTROL, serviceControlSelector } from "../../routes/config/channels/servicesPanel.shared.ts";
import { ancestorOf, attributeOf, elementIn, parseMarkup } from "../kit/dom.ts";
import { createImmediateSave, readAcceptedServicesPanel, serviceRowOf, serviceTagOf, servicesSection } from "./saveQueue.ts";
import { ACTIONS } from "../../routes/kit/clientActions.shared.ts";
import { registerAction } from "../kit/actions/actionRegistry.ts";
import { setDisclosure } from "../kit/controls.ts";

// The selector of a service row's automatic login switch.
const LOGIN_SWITCH = serviceControlSelector(SERVICE_CONTROL.marks.login);

// The automatic-ranking switch. A refusal leaves the box to the panel the queue puts back, which holds the choice the server last answered with, whatever the change
// refused asked for, and a failed request to the panel the queue reads afresh, which holds the choice the server holds.
const rankingSave = createImmediateSave<AutomaticRankingSave>({

  body: (_key, enabled) => ({ enabled } satisfies AutomaticRankingBody),
  failure: () => "Failed to save automatic ranking",
  url: "/config/automatic-ranking"
});

// Each service's anchor, keyed by its tag. A refusal leaves every anchor to the panel the queue puts back, which reads each as the server last answered it, and a
// failed request to the panel the queue reads afresh, which reads each as the server holds it.
const anchorSave = createImmediateSave<ServiceAnchorSave>({

  body: (service, anchored) => ({ anchored, service } satisfies ServiceAnchorBody),
  failure: () => "Failed to save the service anchor",
  url: "/config/service-anchors"
});

/* Each service's automatic login switch, keyed by its tag. Its failure words name the switch by the label its row's switch carries, so they read in the form the
 * server rendered for that service. A refusal puts the switches back: with a list saved the queue puts back the panel last accepted, and with none saved the
 * queue puts back no panel and runs the switch's restore, which sets every switch box to the state the panel last accepted holds for it. A failed request reads
 * the panel afresh, whose landing sets every switch box to the state the server holds, and the same put-back runs only where that read does not go through. The
 * queue runs the restore once however many switch saves the failure ended, and every save it discarded has left the queue by then, so the one pass reaches the
 * box of each of them, another service's among them.
 */
const loginSave = createImmediateSave<AutomaticLoginSave>({

  body: (service, enabled) => ({ enabled, service } satisfies AutomaticLoginBody),
  failure: (service) => "Failed to save the " + loginLabel(service) + " switch",
  restore: restoreLoginSwitches,
  url: "/config/automatic-login"
});

/**
 * Reads the label a service's automatic login switch carries, the words its failure names the switch by.
 * @param service - The service's tag.
 * @returns The label.
 * @throws An Error naming the service when the panel holds no row for it.
 */
function loginLabel(service: string): string {

  const row = serviceRowOf(servicesSection(), service);

  if(!row) {

    throw new Error("The Services panel holds no row for " + service + ".");
  }

  return attributeOf(elementIn(row, LOGIN_SWITCH, HTMLInputElement), "data-label");
}

// Set every automatic login switch box to the state the panel last accepted holds for it.
function restoreLoginSwitches(): void {

  const accepted = parseMarkup(document, readAcceptedServicesPanel());

  for(const box of servicesSection().querySelectorAll<HTMLInputElement>(LOGIN_SWITCH)) {

    const held = serviceRowOf(accepted, serviceTagOf(box))?.querySelector(LOGIN_SWITCH);

    if(held) {

      box.checked = held.hasAttribute("checked");
    }
  }
}

/**
 * Starts the Services tab's controls that save as they change: each control's action, which saves the state its box shows, and the action of a login switch's
 * note.
 */
export function startImmediateSaves(): void {

  registerAction(ACTIONS.saveAutomaticLogin, (target) => {

    if(target instanceof HTMLInputElement) {

      loginSave.save(serviceTagOf(target), target.checked);
    }
  });

  registerAction(ACTIONS.saveAutomaticRanking, (target) => {

    if(target instanceof HTMLInputElement) {

      rankingSave.save("enabled", target.checked);
    }
  });

  registerAction(ACTIONS.saveServiceAnchor, (target) => {

    if(target instanceof HTMLInputElement) {

      anchorSave.save(serviceTagOf(target), target.checked);
    }
  });

  registerAction(ACTIONS.toggleServiceLoginNote, (target) => {

    const login = ancestorOf(target, ".service-login", HTMLElement);

    setDisclosure(login, { button: target, open: !login.classList.contains(LOGIN_NOTE_OPEN_CLASS), openClass: LOGIN_NOTE_OPEN_CLASS });
  });
}
