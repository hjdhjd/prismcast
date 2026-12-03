/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * saves.ts: The Services tab's controls that save as they change: the automatic-ranking switch, each service's anchor and each service's automatic login switch,
 * with the note a login switch opens.
 */
import type { AutomaticLoginSave, AutomaticRankingSave, ServiceAnchorSave } from "../../routes/config/channels/endpoints/service.shared.ts";
import { ancestorOf, attributeOf, elementIn, placeMarkup } from "../kit/dom.ts";
import { createImmediateSave, readAcceptedServicesPanel, serviceRowOf, servicesSection } from "./saveQueue.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { setDisclosure } from "../kit/controls.ts";

// The selector of a service row's automatic login switch.
const LOGIN_SWITCH = "[data-service-control=\"login\"]";

// The automatic-ranking switch. A refusal leaves the box to the panel the queue puts back, which holds the choice the server last answered with, whatever the change
// refused asked for, and a failed request to the panel the queue reads afresh, which holds the choice the server holds.
const rankingSave = createImmediateSave<AutomaticRankingSave>({

  body: (_key, enabled) => ({ enabled }),
  failure: () => "Failed to save automatic ranking",
  landed: (_key, answer) => answer.enabled ? "Automatic ranking is on." : "Automatic ranking is off.",
  url: "/config/automatic-ranking"
});

// Each service's anchor, keyed by its tag. A refusal leaves every anchor to the panel the queue puts back, which reads each as the server last answered it, and a
// failed request to the panel the queue reads afresh, which reads each as the server holds it. A landing names the service by its row.
const anchorSave = createImmediateSave<ServiceAnchorSave>({

  body: (service, anchored) => ({ anchored, service }),
  failure: () => "Failed to save the service anchor",
  landed: (service, answer) => (serviceRowOf(servicesSection(), service)?.getAttribute("data-name") ?? service) + (answer.anchored ? " is anchored." : " is released."),
  url: "/config/service-anchors"
});

/* Each service's automatic login switch, keyed by its tag. Its landing and its failure words name the switch by the label its row's switch carries and the service
 * by the row's name, so each reads in the form the server rendered for that service. A refusal puts the switches back: with a list saved the queue puts back the
 * panel last accepted, and with none saved the queue puts back no panel and runs the switch's restore, which sets every switch box to the state the panel last
 * accepted holds for it. A failed request reads the panel afresh, whose landing sets every switch box to the state the server holds, and the same put-back runs only
 * where that read does not go through. The queue runs the restore once however many switch saves the failure ended, and every save it discarded has left the queue
 * by then, so the one pass reaches the box of each of them, another service's among them.
 */
const loginSave = createImmediateSave<AutomaticLoginSave>({

  body: (service, enabled) => ({ enabled, service }),
  failure: (service) => "Failed to save the " + loginWords(service).label + " switch",
  landed: (service, answer) => {

    const { label, name } = loginWords(service);

    return label + " is " + (answer.enabled ? "on" : "off") + " for " + name + ".";
  },
  restore: restoreLoginSwitches,
  url: "/config/automatic-login"
});

/**
 * Reads the words a service's automatic login switch is named by: the label its row's switch carries and the row's name.
 * @param service - The service's tag.
 * @returns The label and the name.
 * @throws An Error naming the service when the panel holds no row for it.
 */
function loginWords(service: string): { readonly label: string; readonly name: string } {

  const row = serviceRowOf(servicesSection(), service);

  if(!row) {

    throw new Error("The Services panel holds no row for " + service + ".");
  }

  return { label: attributeOf(elementIn(row, LOGIN_SWITCH, HTMLInputElement), "data-label"), name: attributeOf(row, "data-name") };
}

// Set every automatic login switch box to the state the panel last accepted holds for it.
function restoreLoginSwitches(): void {

  const accepted = document.createElement("template");

  placeMarkup(accepted, readAcceptedServicesPanel());

  for(const box of servicesSection().querySelectorAll<HTMLInputElement>(LOGIN_SWITCH)) {

    const held = serviceRowOf(accepted.content, attributeOf(ancestorOf(box, ".service-row", HTMLElement), "data-tag"))?.querySelector(LOGIN_SWITCH);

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

      loginSave.save(attributeOf(ancestorOf(target, ".service-row", HTMLElement), "data-tag"), target.checked);
    }
  });

  registerAction(ACTIONS.saveAutomaticRanking, (target) => {

    if(target instanceof HTMLInputElement) {

      rankingSave.save("enabled", target.checked);
    }
  });

  registerAction(ACTIONS.saveServiceAnchor, (target) => {

    if(target instanceof HTMLInputElement) {

      anchorSave.save(attributeOf(ancestorOf(target, ".service-row", HTMLElement), "data-tag"), target.checked);
    }
  });

  registerAction(ACTIONS.toggleServiceLoginNote, (target) => {

    const login = ancestorOf(target, ".service-login", HTMLElement);

    setDisclosure(login, { button: target, open: !login.classList.contains("service-login-expanded"), openClass: "service-login-expanded" });
  });
}
