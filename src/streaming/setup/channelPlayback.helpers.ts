/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channelPlayback.helpers.ts: The recording stand-in for the manifest interceptor handle that the channel establishment's rows and the first-tune reload's rows share.
 */

import type { ManifestInterceptionResult, ManifestInterceptorHandle } from "../../browser/network/manifestInterceptor.ts";
import type { Nullable } from "../../types/index.ts";

/* A recording stand-in for the interceptor handle. Every method the composition or the adjudication stage can reach appends to the shared step log, so a row
 * reads the whole sequence out of one array rather than correlating separate counters. then() is instrumented on the promise, which is what lets a row prove
 * whether the interception was consulted at all and, where it was, that the read landed after the finalize fired.
 */
export function makeHandle(steps: string[], interception: Nullable<ManifestInterceptionResult> = null): ManifestInterceptorHandle {

  const settled = Promise.resolve(interception);

  const promise = {

    then: (onFulfilled?: ((value: Nullable<ManifestInterceptionResult>) => unknown) | null,
      onRejected?: ((reason: unknown) => unknown) | null): Promise<unknown> => {

      steps.push("promise-read");

      return settled.then(onFulfilled, onRejected);
    }
  } as Promise<Nullable<ManifestInterceptionResult>>;

  const handle: ManifestInterceptorHandle = {

    dispose: (): void => {

      steps.push("dispose");
    },
    finalize: (directTune: boolean): void => {

      steps.push("finalize:" + String(directTune));
    },
    // A refusal no row resolves: the composition hands the handle's promise on without reading it.
    manifestRefusal: Promise.withResolvers<number>().promise,
    markChannelSelectionStart: (): void => {

      steps.push("epoch");
    },
    promise,
    [Symbol.dispose]: (): void => {

      steps.push("dispose");
    }
  };

  return handle;
}
