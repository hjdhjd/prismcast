/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * errors.ts: Error formatting and handling utilities for PrismCast.
 */

import { TimeLimitError } from "../waits/delay.ts";

/* These helpers group the error-handling primitives shared across the application: normalizers that turn an arbitrary thrown value into log-ready text or into
 * an Error, and classifiers of browser-state failures, so a retry loop aborts as soon as the session it was retrying against is gone, a caller can tell a page
 * that died apart from a subject that was never there, a page still loading when its navigation ran out of time reads apart from one that failed outright, and
 * a command Chrome never answered reads apart from one it refused.
 */

// The words Puppeteer's protocol timeout writes into the error it rejects a command with, after the command's method name.
const PROTOCOL_TIMEOUT_MARKER = "timed out. Increase the 'protocolTimeout'";

/**
 * Strips a text's trailing sentence punctuation, a run of periods, exclamation marks and question marks, so the sentence a log line carries the text in supplies
 * its own ending and never doubles one. This is the one statement of that rule: formatError applies it to every error's text, and a line quoting a site's own
 * words applies it to them.
 * @param text - The text to strip.
 * @returns The text without its trailing sentence punctuation.
 */
export function stripTrailingPunctuation(text: string): string {

  return text.replace(/[.!?]+$/, "");
}

/**
 * Formats an error for logging by extracting the message if available, falling back to string conversion for non-Error objects. Trailing punctuation is stripped
 * to allow callers to add consistent punctuation in their log format strings.
 * @param error - The error to format.
 * @returns A string representation suitable for logging, without trailing punctuation.
 */
export function formatError(error: unknown): string {

  let message: string;

  if(error instanceof Error) {

    message = error.message;
  } else if(error && (typeof (error as { message?: unknown }).message === "string")) {

    message = (error as { message: string }).message;
  } else {

    message = String(error);
  }

  return stripTrailingPunctuation(message);
}

/**
 * Formats an error and its cause chain for logging: the formatError text of the error and of each cause behind it in turn, joined by ": ". A link whose text is
 * empty is skipped, because Puppeteer's closed-target error carries a cause with no message, and a link that is an Error named anything but Error is written as its
 * name ahead of its text, so a ReferenceError thrown in the browser reads as one. A TimeLimitError is written as its text alone, because it is one of PrismCast's
 * own limits, whose sentence already says what ran out.
 * @param error - The error to format.
 * @returns The chain's texts joined, without trailing punctuation.
 */
export function formatErrorChain(error: unknown): string {

  const texts: string[] = [];

  let link: unknown = error;

  do {

    const text = formatError(link);

    if(text !== "") {

      texts.push(((link instanceof Error) && (link.name !== "Error") && !(link instanceof TimeLimitError)) ? (link.name + ": " + text) : text);
    }

    link = (link instanceof Error) ? link.cause : undefined;
  } while(link !== undefined);

  return texts.join(": ");
}

/**
 * Answers whether an error, or any error behind it in its cause chain, meets a predicate. The chain is walked as formatErrorChain walks it, from the error through
 * each cause in turn, so a reader asking what a failure carries finds it whether the failure was thrown as it stands or wrapped by a caller that stated it.
 * @param error - The error to check.
 * @param predicate - The question asked of each link.
 * @returns True when the error or one of its causes meets the predicate.
 */
export function someInErrorChain(error: unknown, predicate: (link: unknown) => boolean): boolean {

  let link: unknown = error;

  do {

    if(predicate(link)) {

      return true;
    }

    link = (link instanceof Error) ? link.cause : undefined;
  } while(link !== undefined);

  return false;
}

/**
 * Normalizes an unknown rejection value into an Error. An Error passes through unchanged; any other value becomes an Error whose message is the value's
 * formatted text, with the original value kept as its cause so nothing is lost.
 * @param error - The value a promise rejected with or a catch received.
 * @returns The value itself when it is an Error, otherwise a new Error carrying it as the cause.
 */
export function toError(error: unknown): Error {

  return (error instanceof Error) ? error : new Error(formatError(error), { cause: error });
}

/**
 * Checks whether an error indicates that the browser page or session has been closed or is otherwise unrecoverable. These errors should cause immediate abort of
 * any retry loops rather than continuing to retry an operation that will never succeed. Common unrecoverable errors include closed targets, closed sessions, and
 * detached frames (which occur when the page has been closed mid-operation).
 *
 * Matching ignores case. The same dead state reaches callers with different capitalization depending on which Puppeteer or CDP surface raised it, and a
 * differently-capitalized closed target is the same closed target.
 * @param error - The error to check.
 * @returns True if the error indicates a closed or unrecoverable state.
 */
export function isSessionClosedError(error: unknown): boolean {

  const message = formatError(error).toLowerCase();

  const unrecoverablePatterns = [ "target closed", "session closed", "detached frame" ];

  return unrecoverablePatterns.some((pattern) => message.includes(pattern));
}

/**
 * Checks whether an error means the DOM world an operation ran in ceased to exist. Two failure families union here: the page, target, or session is gone (what
 * isSessionClosedError already covers), and the execution context or frame was torn down by a navigation or a teardown while the page itself may live on.
 *
 * The question this answers is about the world, not the work. An operation that failed this way reached no verdict on its own subject, so a caller deciding
 * whether to discard cached state about that subject learns nothing from it and must keep the state.
 *
 * The context and frame wordings are matched as exact phrases rather than single words. A lone "destroyed" or "detached" turns up in errors that have nothing to
 * do with page death - a DOM node detached from its document, an object destroyed by an unrelated teardown - and matching those would route ordinary failures
 * into page-death handling. The phrases are the CDP error family; each one does not reach every call surface, since the evaluate wrapper rewrites the
 * cannot-find-context wording into the context-destroyed one, but other Puppeteer surfaces still emit it directly.
 *
 * Composing isSessionClosedError formats the message twice on a call that matches neither family. That trade is deliberate: the session-closed patterns stay
 * stated in exactly one place, and this runs only on an error path.
 * @param error - The error to check.
 * @returns True if the error indicates the page, execution context, or frame the operation ran in is gone.
 */
export function isPageDeathError(error: unknown): boolean {

  if(isSessionClosedError(error)) {

    return true;
  }

  const message = formatError(error).toLowerCase();

  const contextDeathPatterns = [ "cannot find context with specified id", "execution context is not available", "execution context was destroyed",
    "frame got detached", "frame was detached" ];

  return contextDeathPatterns.some((pattern) => message.includes(pattern));
}

/**
 * Checks whether an error is a navigation wait that ran past its timeout. TimeoutError is the name Puppeteer gives a wait that runs past its timeout, and the waits
 * this is read at are a page's navigations: a page load, a reload, and the wait for a single-page route to land. The name decides rather than the message, because
 * the message's wording differs from one wait to the next.
 *
 * A timeout there says the page was still loading when the wait gave up on it, not that the page is gone or the address is wrong, which is what lets a caller
 * tolerate it, name it in its own words, or try again later. Any value is accepted, and one that carries no such name reads false.
 * @param error - The error to check.
 * @returns True if the error carries the name Puppeteer gives a wait that ran past its timeout.
 */
export function isNavigationTimeoutError(error: unknown): boolean {

  return (error as { readonly name?: unknown } | null | undefined)?.name === "TimeoutError";
}

/**
 * Checks whether an error is a cancellation: the DOMException named AbortError an AbortSignal aborts with when its controller names no reason, which a wait that
 * signal ends rejects with, or any error carrying that name. The name decides rather than the class, as isNavigationTimeoutError's does, because a
 * cancellation reaches a caller as a DOMException from the platform and as an Error from a library alike.
 *
 * A cancelled operation was stopped by its owner and reached no verdict on its own subject, so a caller deciding whether to discard cached state about that
 * subject learns nothing from it and must keep the state. Any value is accepted, and one that carries no such name reads false.
 * @param error - The error to check.
 * @returns True if the error carries the name a cancellation is given.
 */
export function isAbortError(error: unknown): boolean {

  return (error as { readonly name?: unknown } | null | undefined)?.name === "AbortError";
}

/**
 * Checks whether an error is a DevTools Protocol command that ran past the protocol timeout the launch sets. Puppeteer rejects such a command with a
 * ProtocolError whose message names the command and asks for a higher protocolTimeout, and both halves are needed: the class alone also matches a target-closed
 * or connection-closed error and every error reply Chrome sends, and the message alone also matches an error that carries a lapse's text inside its own
 * message, as a launch failure naming its cause does. The class is read by the name Puppeteer gives it, as isNavigationTimeoutError reads TimeoutError, so this
 * module, which every importer of the utilities loads, carries no runtime import of Puppeteer.
 * @param error - The error to check.
 * @returns True if the error is Puppeteer's protocol timeout.
 */
export function isProtocolTimeoutError(error: unknown): boolean {

  return (error instanceof Error) && (error.name === "ProtocolError") && error.message.includes(PROTOCOL_TIMEOUT_MARKER);
}
