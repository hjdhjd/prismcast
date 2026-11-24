/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * actions.ts: The page's one action dispatcher, which routes each press, change, key and submit to the handler its feature registered under the action's id.
 */
import { attributeOf } from "./dom.ts";
import { dropdowns } from "./dropdowns.ts";
import { registeredHandler } from "./actionRegistry.ts";

/* The dispatcher is the page's one primitive for event handling. Each feature registers a named handler in the registry as it starts, and one delegated
 * listener on the document routes every click, change, keydown and submit to the handler its trigger names: an element declares its intent as
 * data-<event>-action="name", with sibling data-* attributes for its arguments. Event mechanics are declared the same way and scoped to their event the same way:
 * data-<event>-prevent-default calls preventDefault and data-<event>-close-dropdown closes the open menus, each for the event its name carries alone, so a
 * <form data-submit-prevent-default> prevents its submit and leaves the keys typed into its fields alone. One reading answers when each fires: the attribute's
 * name.
 *
 * A trigger naming an action no feature registered logs a console warning naming it, so a misspelled name shows itself at its first press.
 */

// The event types the dispatcher reads.
const DISPATCHED_EVENTS = [ "click", "change", "keydown", "submit" ] as const;

/* Modifier handling runs in the capture phase, where the document sees the event before anything between it and the trigger: a close-dropdown modifier closes the
 * open menus before the trigger's own action runs, and a prevented default lands before any element-level listener observes the event.
 *
 * The dispatcher never stops the event's propagation. A stop issued from this capture listener would cancel every later listener invocation for that event, the
 * document's own bubble-phase action dispatch included, so the trigger asking for it would lose its own action. Delegation removes the need for propagation control
 * anyway: dispatchAction resolves the closest trigger, so a trigger nested inside another never fires the outer one, and the outside-click closer decides by
 * containment rather than by whether the click reached it.
 */
function dispatchModifiers(event: Event): void {

  if(!(event.target instanceof Element)) {

    return;
  }

  const prefix = "data-" + event.type + "-";
  const modTarget = event.target.closest("[" + prefix + "prevent-default], [" + prefix + "close-dropdown]");

  if(!modTarget) {

    return;
  }

  if(modTarget.hasAttribute(prefix + "prevent-default")) {

    event.preventDefault();
  }

  if(modTarget.hasAttribute(prefix + "close-dropdown")) {

    dropdowns.close();
  }
}

// Action dispatch runs in the bubble phase, so an element's own listeners run first and an action's handler sees the event after them.
function dispatchAction(event: Event): void {

  if(!(event.target instanceof Element)) {

    return;
  }

  const attribute = "data-" + event.type + "-action";
  const target = event.target.closest("[" + attribute + "]");

  if(!(target instanceof HTMLElement)) {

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

    document.addEventListener(type, dispatchModifiers, { capture: true, signal });
    document.addEventListener(type, dispatchAction, { signal });
  }
}
