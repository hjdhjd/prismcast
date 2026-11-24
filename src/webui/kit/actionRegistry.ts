/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * actionRegistry.ts: The page's one registry of action handlers, which each feature's start-up registers its actions in and the dispatcher reads.
 */
import type { ActionName } from "../../routes/clientActions.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";

/* Each feature registers a named handler through registerAction as it starts, the menus among them, and the dispatcher in actions.ts reads the handler a
 * trigger names. The registry stands apart from the dispatcher because the dispatcher imports the menus, to close them for a close-dropdown modifier, while the
 * menus register their own action, so the menus import the registry rather than the dispatcher and the import graph holds no cycle.
 *
 * A name registers once, and a second registration throws, so no registration silently replaces another.
 */

/**
 * A registered action's handler, told the element carrying the action and the event that reached it.
 */
export type ActionHandler = (target: HTMLElement, event: Event) => void;

// Each registered action's handler, by its name.
const handlers = new Map<string, ActionHandler>();

/**
 * Registers an action's handler.
 * @param name - The action's id.
 * @param handler - Its handler.
 * @throws An Error naming the action when it is already registered.
 */
export function registerAction(name: ActionName, handler: ActionHandler): void {

  if(handlers.has(name)) {

    throw new Error("Action \"" + name + "\" is already registered. Action names must be globally unique.");
  }

  handlers.set(name, handler);
}

/**
 * Reads the handler registered under an action's name, for the dispatcher.
 * @param name - The name a trigger carries.
 * @returns The handler, or null when no feature registered one under the name.
 */
export function registeredHandler(name: string): Nullable<ActionHandler> {

  return handlers.get(name) ?? null;
}
