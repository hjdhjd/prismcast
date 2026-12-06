/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * streamContext.ts: AsyncLocalStorage-based stream context for automatic log correlation.
 */

import { AsyncLocalStorage } from "node:async_hooks";

/* This module provides an AsyncLocalStorage-based context that automatically propagates through async/await chains. When a stream request is handled, we establish a
 * context containing the stream ID and other metadata. All code executed within that async context can retrieve this information without explicit parameter passing.
 *
 * This is particularly useful for logging - log statements anywhere in the call chain automatically include the stream ID prefix without functions needing to accept
 * and pass through a streamId parameter.
 *
 * A timer's callback runs in the context its timer was armed in. A setInterval or setTimeout armed outside a stream therefore starts with no context, and a
 * callback that serves a stream re-establishes the stream's context by calling runWithStreamContext() at its start. The opposite case is a timer armed inside a
 * stream's context for work that belongs to the process rather than to that stream...its callback runs through runOutsideStreamContext(), so nothing the work
 * does is attributed to the stream that happened to arm it.
 */

/**
 * Stream context containing metadata for the current stream operation. This interface is extensible - additional fields can be added as needed without changing
 * function signatures throughout the codebase.
 */
export interface StreamContext {

  // Friendly channel name (e.g., "NBC", "CNN"). Optional because ad-hoc URL streams may not have a channel name.
  channelName?: string;

  // Lazy resolver for the current show name. Returns the show name from the live cache at call time, so the value always reflects the current program even as
  // shows change during a long-running stream. Optional because ad-hoc URL streams and non-monitor contexts have no show name lookup.
  showNameResolver?: () => string;

  // Unique stream identifier used for log correlation.
  streamId: string;

  // The URL being streamed.
  url?: string;
}

// AsyncLocalStorage instance for stream context. This is the core mechanism that allows context to propagate through async calls.
const streamContextStorage = new AsyncLocalStorage<StreamContext>();

/**
 * Runs a function within a stream context. All async operations called within the function will have access to the stream context via getStreamContext() and
 * getStreamId(). This should be called at stream entry points (request handlers) and at the start of a timer callback that serves a stream when its timer was
 * armed outside that stream's context, which is where the context has to be re-established.
 * @param context - The stream context containing streamId and optional metadata.
 * @param fn - The async function to run within the context.
 * @returns The result of the function.
 */
export async function runWithStreamContext<T>(context: StreamContext, fn: () => Promise<T>): Promise<T> {

  return streamContextStorage.run(context, fn);
}

/**
 * Runs a function as no stream's work. The stream context is cleared while the function runs, every continuation the function starts inherits the cleared
 * context, and the enclosing context is back in place once the function returns. This is the one way a callback armed inside a stream's context runs as no
 * stream's work, used by timers whose work belongs to the process rather than to the stream that armed them, so nothing they log carries that stream's ID.
 * @param fn - The function to run outside any stream context.
 * @returns The result of the function.
 */
export function runOutsideStreamContext<T>(fn: () => T): T {

  return streamContextStorage.exit(fn);
}

/**
 * Retrieves the full stream context for the current async operation.
 * @returns The stream context, or undefined if not running within a stream context.
 */
export function getStreamContext(): StreamContext | undefined {

  return streamContextStorage.getStore();
}

/**
 * Convenience function to retrieve just the stream ID from the current context.
 * @returns The stream ID, or undefined if not running within a stream context.
 */
export function getStreamId(): string | undefined {

  return streamContextStorage.getStore()?.streamId;
}

/**
 * Resolves the current show name from the stream context's lazy resolver. Returns an empty string if no resolver is set or no show name is available. Named
 * distinctly from getShowName in streaming/dvr/showInfo.ts (a direct, numeric-streamId cache lookup) so callers are never confused about which one they have.
 * @returns The current show name, or an empty string.
 */
export function resolveContextShowName(): string {

  const resolver = streamContextStorage.getStore()?.showNameResolver;

  return resolver ? resolver() : "";
}
