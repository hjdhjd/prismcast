/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * adRetryHold.ts: The hold on an ad SDK's config retries in a stream's page for PrismCast.
 */

import type { Page } from "puppeteer-core";
import { withEvaluateBound } from "../../utils/index.ts";

/* The hosts the hold acts on, each matched exactly. A host joins by adding its line here and nothing else, because the list reaches the page as the script's argument.
 * Whoever adds one checks these first, because the hold stops none of them: a retry that runs in a worker, whose requests are never wrapped; a handler assigned
 * before send() that re-sends the same request object, which runs ahead of the watch and re-opens the request before the watch can read its failure; and a retry
 * on a synchronous XMLHttpRequest whose network failure throws from send() with no event, so it never counts.
 */
const HELD_HOSTS: readonly string[] = [

  "cdn-media.brightline.tv"
];

/**
 * Installs the hold on a stream's page. Called while createPageWithCapture() (pageCapture.ts) prepares the page, before navigation, so the script runs ahead of site code
 * in the main frame and in the frames Puppeteer knows at attach. A worker's requests stay unwrapped.
 *
 * An ad SDK can answer a failed config request by requesting its fallback config at once, and answer that failure the same way, without limit. Behind a DNS filter
 * that refuses its host, each attempt fails on the spot, so the loop runs as fast as the page can issue it, and what Puppeteer's Network session keeps per request
 * grows the renderer's heap until the renderer crashes (measured 2026-11-02). The loop starts in the page, so the page ends it, and nothing answers, fakes or routes
 * around the filter's block. A request to a listed host goes out until one to that host in this document fails, and from then on nothing more goes to that host: an
 * XMLHttpRequest's send() returns without sending, so the request stays opened and fires no event, and fetch() returns a promise that never settles.
 *
 * An XMLHttpRequest fails when it finishes with anything but 200, an in-flight abort and a timeout included, and a fetch fails when it rejects or resolves with anything
 * but 200. A synchronous XMLHttpRequest's network failure throws from send() with no event, so it never counts. Each host's failure is its own, shared by
 * XMLHttpRequest and fetch. The memory dies with its document: a navigation, a tab replacement or a new frame starts empty, a source reload keeps it, and nothing
 * clears it inside a document.
 *
 * The hold has these costs. An open network is unaffected until a request to the host in that document fails, and when its first config request answers with anything
 * but 200, the SDK loses its fallback for that document, which leaves only the ad SDK unconfigured and touches no playback. A held fetch never settles, sends nothing
 * and ignores any abort signal, so its caller's continuation never runs, and only listed ad hosts are affected. An opaque response hides its status, so it never
 * counts: a no-cors loop on HTTP error answers stays unheld, while its rejections count. The watch on a fetch handles native's rejection, so a listed host's caller
 * that ignores one raises no unhandledrejection. Every other host's fetch reports as native, except that a rejection from a cross-origin script loaded without
 * crossorigin, which Chrome mutes, reports in full because the wrapper's frame is the top one.
 * @param page - The stream's page.
 */
export async function installAdRetryHold(page: Page): Promise<void> {

  try {

    await withEvaluateBound(() => page.evaluateOnNewDocument((hosts: readonly string[]): void => {

      // These are read here, ahead of any site code, because a page can replace each of them and the wrappers below sit under every request the page makes.
      const NativePromise = Promise;
      const NativeRequest = Request;
      const NativeUrl = URL;

      // eslint-disable-next-line @typescript-eslint/unbound-method -- Prototype interception: each method is captured here and invoked with its caller's this below.
      const { open: nativeOpen, send: nativeSend } = XMLHttpRequest.prototype;

      // eslint-disable-next-line @typescript-eslint/unbound-method -- The same interception: native fetch is invoked with its caller's this below.
      const nativeFetch = window.fetch;
      const failed = new Set<string>();
      const held = new Set(hosts);
      const targets = new WeakMap<XMLHttpRequest, string>();

      // A request names its host by a string, a URL or a Request. Anything else answers no host and passes unheld, so no conversion runs ahead of a native call.
      const hostOf = (target: unknown): string => {

        const address = (target instanceof NativeRequest) ? target.url : target;

        return ((typeof address === "string") || (address instanceof NativeUrl)) ? (NativeUrl.parse(address, document.baseURI)?.hostname ?? "") : "";
      };

      // A request can be opened again for another address after an earlier send, and a native open fires this event on its way back to opened, so the watch reads the
      // host the request points at and acts only as the request finishes.
      const watch = (event: Event): void => {

        const request = event.currentTarget as XMLHttpRequest;
        const host = targets.get(request);

        if((host !== undefined) && (request.readyState === request.DONE) && (request.status !== 200)) {

          failed.add(host);
        }
      };

      // The native call comes first, so an address it refuses throws its own error before anything here reads it. It takes the caller's arguments unchanged, because
      // an explicit undefined for async makes a request synchronous where an omitted async does not.
      XMLHttpRequest.prototype.open = function(this: XMLHttpRequest, ...args: [string, string | URL, boolean?, (string | null)?, (string | null)?]): void {

        Reflect.apply(nativeOpen, this, args);

        const host = hostOf(args[1]);

        if(held.has(host)) {

          targets.set(this, host);
        } else {

          targets.delete(this);
        }
      };

      /* The watch is a listener added here because the SDK assigns onreadystatechange only after send() returns, and a listener runs ahead of a handler assigned after
       * it. The failure records before the SDK's handler retries, so that first retry is already held. The one shared listener also collapses to a single registration
       * on a request sent again.
       */
      XMLHttpRequest.prototype.send = function(this: XMLHttpRequest, ...args: [(Document | XMLHttpRequestBodyInit | null)?]): void {

        const host = targets.get(this);

        if(host !== undefined) {

          if(failed.has(host)) {

            return;
          }

          this.addEventListener("readystatechange", watch);
        }

        Reflect.apply(nativeSend, this, args);
      };

      /* This stays non-async, because an async wrapper hands its caller a promise of its own, and the caller of an unheld fetch gets native's promise itself. The watch
       * is a side chain with a handler for each outcome, neither able to throw, so it raises no unhandled rejection of its own.
       */
      window.fetch = function(this: unknown, ...args: Parameters<typeof window.fetch>): Promise<Response> {

        const host = hostOf(args[0]);

        if(failed.has(host)) {

          return NativePromise.withResolvers<Response>().promise;
        }

        const answer = Reflect.apply(nativeFetch, this, args);

        if(held.has(host)) {

          void answer.then((response: Response): void => {

            if((response.status !== 200) && (response.type !== "opaque") && (response.type !== "opaqueredirect")) {

              failed.add(host);
            }
          }, (): void => {

            failed.add(host);
          });
        }

        return answer;
      };
    }, HELD_HOSTS));
  } catch {

    // Best-effort, exactly like suppressPageAudio's override. A stream plays on without the hold, so a failed registration must not fail the tune it accompanies, at the
    // cost of that page going unheld with nothing logged. A stream's abort swallowed here surfaces at the establishment's next bounded call.
  }
}
