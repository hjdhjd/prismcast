/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * observer.ts: The one call that tells an observer of an event, containing the observer's throw with one warning.
 */

import { LOG } from "./logging/logger.ts";
import type { Nullable } from "../types/index.ts";
import { formatError } from "./errors/errors.ts";

/* An observer is a function the composition root or a subscriber hands a module to be told of an event the module owns, a stop it wrote or a list it changed,
 * so the module stays free of what is done about the event. Its contract is fire-and-forget: the module tells it at the event and goes on, so a throw from it
 * must never fail the module's own work, and it is contained with one warning that names the observer, so the fault is still seen. Every module that tells an
 * observer tells it here, so that contract and its warning's words are written once.
 */

/**
 * Tells an observer of an event, fire-and-forget: does nothing while no observer is set, and otherwise calls it once with the arguments handed in, containing a
 * synchronous throw with one warning that names the observer, so the work that told it goes on.
 * @param name - The observer's name, as its warning names it.
 * @param observer - The observer, or null while none is set.
 * @param args - The arguments the observer is told, checked against the observer's own parameters.
 */
export function tellObserver<A extends unknown[]>(name: string, observer: Nullable<(...args: A) => void>, ...args: NoInfer<A>): void {

  if(!observer) {

    return;
  }

  try {

    observer(...args);
  } catch(error) {

    LOG.warn("The %s observer failed: %s.", name, formatError(error));
  }
}
