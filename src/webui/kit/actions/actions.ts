/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * actions.ts: The page's one action dispatcher, which routes each press, change, key and submit to the handler its feature registered under the action's id, and
 * the one reading of the trigger an event runs, which the dispatcher and the channel table's focus carry share.
 */

import { ACTION_ATTRIBUTES, DISPATCHED_EVENTS, PREVENT_DEFAULT_ATTRIBUTES } from "../../../routes/kit/clientActions.shared.ts";
import type { DispatchedEvent } from "../../../routes/kit/clientActions.shared.ts";
import type { Nullable } from "../../../types/common.shared.ts";
import { attributeOf } from "../dom.ts";
import { registeredHandler } from "./actionRegistry.ts";

/* The dispatcher is the page's one primitive for event handling. Each feature registers a named handler in the registry as it starts, and one delegated
 * listener on the document routes every click, change, keydown and submit to the handler its trigger names: an element declares its intent as
 * data-<event>-action="name", with sibling data-* attributes for its arguments. An event's default is declared the same way and scoped to its event the same
 * way: data-<event>-prevent-default calls preventDefault for the event its name carries alone, so a <form data-submit-prevent-default> prevents its submit and
 * leaves the keys typed into its fields alone. One reading answers when it fires: the attribute's name.
 *
 * A trigger naming an action no feature registered logs a console warning naming it, so a misspelled name shows itself at its first press.
 */

/* A prevented default runs in the capture phase, where the document sees the event before anything between it and the trigger, so it lands before any
 * element-level listener observes the event.
 *
 * The dispatcher never stops the event's propagation. A stop issued from this capture listener would cancel every later listener invocation for that event, the
 * document's own bubble-phase action dispatch included, so the trigger asking for it would lose its own action. Delegation removes the need for propagation control
 * anyway: dispatchAction resolves the closest trigger, so a trigger nested inside another never fires the outer one.
 */
function dispatchModifiers(event: Event, type: DispatchedEvent): void {

  if((event.target instanceof Element) && event.target.closest("[" + PREVENT_DEFAULT_ATTRIBUTES[type] + "]")) {

    event.preventDefault();
  }
}

/**
 * Reads the trigger an event of a type on an element runs: the nearest element at or above it carrying that type's action. A press on a button that invokes a
 * popover resolves no trigger outside that button, because the press is the menu's: the tag filter's button sits inside its sortable header, whose action would
 * otherwise sort the table at every open. The dispatcher runs each event's action by this reading, and a feature that reads which action a control runs, the
 * channel table's focus carry among them, reads it here.
 * @param element - The element the event reached.
 * @param type - The event's type.
 * @returns The trigger, or null where none runs.
 */
export function triggerOf(element: Element, type: DispatchedEvent): Nullable<HTMLElement> {

  const attribute = ACTION_ATTRIBUTES[type];
  const target = element.closest("[" + attribute + "]" + ((type === "click") ? ", [popovertarget]" : ""));

  return ((target instanceof HTMLElement) && target.hasAttribute(attribute)) ? target : null;
}

// Action dispatch runs in the bubble phase, so an element's own listeners run first and an action's handler sees the event after them.
function dispatchAction(event: Event, type: DispatchedEvent): void {

  const attribute = ACTION_ATTRIBUTES[type];
  const target = (event.target instanceof Element) ? triggerOf(event.target, type) : null;

  if(!target) {

    return;
  }

  const action = attributeOf(target, attribute);
  const handler = registeredHandler(action);

  if(handler) {

    handler(target, event);

    return;
  }

  // eslint-disable-next-line no-console -- A trigger naming no registered action is a fault in the page, which the console names for whoever reads it.
  console.warn("No handler registered for " + attribute + "=\"" + action + "\".");
}

/**
 * Starts the dispatcher: the capture and bubble listeners for each event type it reads, for the page's life.
 * @param signal - The page's signal, which owns the listeners.
 */
export function startActions(signal: AbortSignal): void {

  for(const type of DISPATCHED_EVENTS) {

    document.addEventListener(type, (event) => {

      dispatchModifiers(event, type);
    }, { capture: true, signal });
    document.addEventListener(type, (event) => {

      dispatchAction(event, type);
    }, { signal });
  }
}
