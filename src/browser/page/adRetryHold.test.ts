/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * adRetryHold.test.ts: Unit tests for the hold on an ad SDK's config retries. Each row runs the registered script from its source in a fresh context, as a new
 * document runs it, over a request double built on EventTarget, so a listener and an assigned handler fire in the order a real request fires them, and over a scripted
 * native fetch that answers as the row sets it.
 */

import { assertNoUnhandledRejections, firstOf, makeFakePage } from "../../testing.helpers.ts";
import { describe, mock, test } from "node:test";
import type { Nullable } from "../../types/index.ts";
import assert from "node:assert/strict";
import { setImmediate as immediate } from "node:timers/promises";
import { installAdRetryHold } from "./adRetryHold.ts";
import { runInNewContext } from "node:vm";

const HOST = "cdn-media.brightline.tv";
const HOST_URL = "https://" + HOST + "/config/v3/1018.json";
const OTHER_URL = "https://www.example.com/config.json";
const SECOND_HOST = "second.example.com";
const SECOND_URL = "https://" + SECOND_HOST + "/config.json";

// An address that reads like the host at each place a loose match would look: its suffix, its prefix, a subdomain, the path and the userinfo.
const LOOKALIKE_URLS = [ "https://" + HOST + ".example.com/c.json", "https://x" + HOST + "/c.json", "https://sub." + HOST + "/c.json",
  "https://www.example.com/" + HOST + "/c.json", "https://" + HOST + "@www.example.com/c.json" ];

// What reached one native method: its receiver and the exact arguments it was called with.
interface NativeCall {

  readonly args: unknown[];
  readonly self: unknown;
}

// The request double: the members a row and the script reach.
interface RequestDouble {

  addEventListener: (type: string, listener: () => void) => void;
  finish: (status: number) => void;
  onreadystatechange: () => void;
  open: (...args: unknown[]) => unknown;
  readyState: number;
  send: (...args: unknown[]) => unknown;
  status: number;
}

// One new document: its globals, what reached each native method, its wrapped fetch, its request class and what its native fetch answers next.
interface Realm {

  answer: () => Promise<unknown>;
  readonly context: Record<string, unknown>;
  readonly fetch: (...args: unknown[]) => Promise<unknown>;
  readonly fetches: NativeCall[];
  readonly opens: NativeCall[];
  readonly request: () => RequestDouble;
  readonly sends: NativeCall[];
}

/**
 * Runs the registered script as a new document, on a request class of its own. An assigned handler registers as a listener when it is first assigned, as an event
 * handler attribute does, so its place among the listeners is the one a real request gives it.
 * @param options - The document's base address, and the host list the script runs with, the registered one unless the row supplies its own.
 * @returns The new document.
 */
async function newDocument({ baseURI = "https://www.example.com/player/", hosts }: { baseURI?: string; hosts?: readonly string[] } = {}): Promise<Realm> {

  const fake = makeFakePage({ onEvaluateOnNewDocument: (call): void => { call.resolve({ identifier: "hold" }); } });

  await installAdRetryHold(fake.page);

  const [ script, registered ] = firstOf(fake.newDocumentScripts, "the hold's script").args;
  const fetches: NativeCall[] = [];
  const opens: NativeCall[] = [];
  const sends: NativeCall[] = [];

  class RequestClass extends EventTarget {

    public readonly DONE = 4;
    public readyState = 0;
    public status = 0;
    private handler: Nullable<() => void> = null;

    public set onreadystatechange(value: () => void) {

      if(this.handler === null) {

        this.addEventListener("readystatechange", (): void => { this.handler?.(); });
      }

      this.handler = value;
    }

    // A request finishes as a native one does. An answered request passes through its headers and loading states first, each firing its change, where a network
    // failure goes straight to done. The change at done comes first, and loadend after every handler of that event has run.
    public finish(status: number): void {

      this.status = status;

      if(status !== 0) {

        for(const state of [ 2, 3 ]) {

          this.readyState = state;
          this.dispatchEvent(new Event("readystatechange"));
        }
      }

      this.readyState = 4;
      this.dispatchEvent(new Event("readystatechange"));
      this.dispatchEvent(new Event("loadend"));
    }

    public open(...args: unknown[]): void {

      opens.push({ args, self: this });

      if(URL.parse(args[1] as string, baseURI) === null) {

        throw new SyntaxError("The native open refused the address.");
      }

      // A request leaving any other state fires its change on the way to opened, its status cleared, as a native open does.
      this.status = 0;

      if(this.readyState !== 1) {

        this.readyState = 1;
        this.dispatchEvent(new Event("readystatechange"));
      }
    }

    public send(...args: unknown[]): void {

      sends.push({ args, self: this });
    }
  }

  // The native fetch records its receiver and arguments and hands back whatever promise the row scripted.
  function nativeFetch(this: unknown, ...args: unknown[]): Promise<unknown> {

    fetches.push({ args, self: this });

    return realm.answer();
  }

  const context: Record<string, unknown> = { Request, URL, XMLHttpRequest: RequestClass, document: { baseURI }, fetch: nativeFetch };

  context["window"] = context;

  runInNewContext("(" + String(script) + ")(" + JSON.stringify(hosts ?? registered) + ")", context);

  const realm: Realm = {

    answer: async (): Promise<unknown> => ({ status: 200, type: "basic" }),
    context,
    fetch: context["fetch"] as Realm["fetch"],
    fetches,
    opens,
    request: (): RequestDouble => new RequestClass(),
    sends
  };

  return realm;
}

/**
 * Opens and sends one request in a document.
 * @param realm - The document.
 * @param url - The address.
 * @returns The request.
 */
function sent(realm: Realm, url: string | URL): RequestDouble {

  const request = realm.request();

  request.open("GET", url);
  request.send();

  return request;
}

/**
 * Fetches once and lets the side chain settle, whatever the answer, without waiting on the fetch itself, which a broken hold can leave pending.
 * @param realm - The document.
 * @param target - The target.
 * @param answer - The native answer.
 */
async function fetched(realm: Realm, target: unknown, answer: () => Promise<unknown>): Promise<void> {

  realm.answer = answer;

  void realm.fetch(target).catch((): void => { /* The rows read what the rejection did, never the rejection itself. */ });
  await immediate();
}

// A native answer of the given status and type.
const answering = (status: number, type = "basic"): (() => Promise<unknown>) => async (): Promise<unknown> => ({ status, type });

// A native answer that rejects.
const rejecting = async (): Promise<unknown> => Promise.reject(new TypeError("Failed to fetch."));

describe("installAdRetryHold - XMLHttpRequest", () => {

  test("sends the first request to the host that fails and holds the next, which stays opened and fires nothing", async () => {

    const realm = await newDocument();

    sent(realm, HOST_URL).finish(0);

    assert.equal(realm.sends.length, 1, "precondition: the first attempt went out");

    const held = realm.request();
    let fired = 0;

    held.open("GET", HOST_URL);
    held.addEventListener("readystatechange", (): void => { fired++; });
    held.send();

    assert.equal(realm.sends.length, 1, "the next request to the host is not sent");
    assert.equal(held.readyState, 1, "and stays opened");
    assert.equal(fired, 0, "and fires no event");
  });

  for(const status of [ 404, 204 ]) {

    test("holds after a request answered with status " + String(status), async () => {

      const realm = await newDocument();

      sent(realm, HOST_URL).finish(status);
      sent(realm, HOST_URL);

      assert.equal(realm.sends.length, 1, "the answer holds what follows, as a refused connection does");
    });
  }

  test("keeps sending to the host after a 200, until a request fails", async () => {

    const realm = await newDocument();

    sent(realm, HOST_URL).finish(200);
    sent(realm, HOST_URL).finish(200);

    assert.equal(realm.sends.length, 2, "every request after a success goes out");

    sent(realm, HOST_URL).finish(0);
    sent(realm, HOST_URL);

    assert.equal(realm.sends.length, 3, "a later failure holds what follows");
  });

  test("keeps sending when a request is opened again for the host after a 200", async () => {

    const realm = await newDocument();
    const request = sent(realm, HOST_URL);

    request.finish(200);
    request.open("GET", HOST_URL);
    request.send();
    request.finish(200);
    sent(realm, HOST_URL);

    assert.equal(realm.sends.length, 3, "the event on the way back to opened is no failure");
  });

  test("holds the first retry of an SDK that assigns its handler after send", async () => {

    const realm = await newDocument();
    const requests: RequestDouble[] = [];

    // The order the SDK's config function runs in: open, send, and only then the handler, which retries from inside the failure's own event.
    const load = (url: string): void => {

      const request = realm.request();

      requests.push(request);
      request.open("GET", url, true);
      request.send("{}");
      request.onreadystatechange = (): void => {

        if((request.readyState === 4) && (request.status !== 200)) {

          load(HOST_URL);
        }
      };
    };

    load("https://" + HOST + "/config/v3/1024.json");
    firstOf(requests, "the first attempt").finish(0);

    assert.equal(requests.length, 2, "the handler retried");
    assert.equal(realm.sends.length, 1, "and the retry is already held");
  });

  for(const url of [ OTHER_URL, ...LOOKALIKE_URLS ]) {

    test("passes " + url + " through, and its failure holds nothing", async () => {

      const realm = await newDocument();

      sent(realm, url).finish(0);
      sent(realm, url);
      sent(realm, HOST_URL);

      assert.equal(realm.sends.length, 3);
    });
  }

  test("passes another host through after the host has failed", async () => {

    const realm = await newDocument();

    sent(realm, HOST_URL).finish(0);
    sent(realm, OTHER_URL);

    assert.equal(realm.sends.length, 2, "only the host is held");
  });

  test("tracks each listed host on its own, so a failure at one holds no request to another", async () => {

    const realm = await newDocument({ hosts: [ HOST, SECOND_HOST ] });

    sent(realm, HOST_URL).finish(0);

    const second = sent(realm, SECOND_URL);

    assert.equal(realm.sends.length, 2, "the first host's failure holds nothing at the second");

    second.finish(200);
    sent(realm, HOST_URL);

    assert.equal(realm.sends.length, 2, "the second host's success releases nothing at the first");

    sent(realm, SECOND_URL).finish(0);

    assert.equal(realm.sends.length, 3, "precondition: the second host's own failure went out");

    sent(realm, SECOND_URL);

    assert.equal(realm.sends.length, 3, "and the second host holds on its own failure");
  });

  test("resolves a relative address against the document's base, and reads a URL object", async () => {

    const onHost = await newDocument({ baseURI: "https://" + HOST + "/config/v3/" });

    sent(onHost, "1018.json").finish(0);
    sent(onHost, "1018.json");

    assert.equal(onHost.sends.length, 1, "a relative address on a document at the host is the host's");

    const elsewhere = await newDocument();

    sent(elsewhere, "/config/v3/1018.json").finish(0);
    sent(elsewhere, "/config/v3/1018.json");

    assert.equal(elsewhere.sends.length, 2, "a relative address elsewhere is not");

    const byObject = await newDocument();

    sent(byObject, new URL(HOST_URL)).finish(0);
    sent(byObject, new URL(HOST_URL));

    assert.equal(byObject.sends.length, 1, "a URL object names its host");
  });

  test("holds with the page's URL global undefined after the script", async () => {

    const realm = await newDocument();

    realm.context["URL"] = undefined;
    sent(realm, HOST_URL).finish(0);
    sent(realm, HOST_URL);

    assert.equal(realm.sends.length, 1);
  });

  test("hands each native method its receiver and exactly its caller's arguments, and answers nothing", async () => {

    const realm = await newDocument();

    for(const url of [ HOST_URL, OTHER_URL ]) {

      const request = realm.request();

      assert.equal(request.open("GET", url), undefined);
      assert.equal(request.send("body"), undefined);
      assert.deepEqual(realm.opens.at(-1)?.args, [ "GET", url ], "open's argument count reaches the native call unchanged");
      assert.equal(realm.opens.at(-1)?.self, request);
      assert.deepEqual(realm.sends.at(-1)?.args, ["body"]);
      assert.equal(realm.sends.at(-1)?.self, request);
    }

    realm.request().open("GET", OTHER_URL, undefined);

    assert.deepEqual(realm.opens.at(-1)?.args, [ "GET", OTHER_URL, undefined ], "an explicit undefined for async reaches the native call");

    realm.request().open("GET", OTHER_URL, false, "user", "secret");

    assert.deepEqual(realm.opens.at(-1)?.args, [ "GET", OTHER_URL, false, "user", "secret" ]);
  });

  test("passes an object with its own toString unheld", async () => {

    const realm = await newDocument();
    const target = { toString: (): string => HOST_URL };

    sent(realm, target as unknown as string).finish(0);
    sent(realm, target as unknown as string);

    assert.equal(realm.sends.length, 2);
  });

  test("lets a native refusal of the address through and tracks nothing for it", async () => {

    const realm = await newDocument({ baseURI: "about:blank" });
    const request = realm.request();

    assert.throws(() => { request.open("GET", "relative.json"); }, SyntaxError, "the native call's own error reaches the caller");

    request.open("GET", OTHER_URL);
    request.send();
    request.finish(0);
    sent(realm, HOST_URL);

    assert.equal(realm.sends.length, 2, "nothing was held");
  });

  test("reads where a reused request points once it is opened elsewhere", async () => {

    const realm = await newDocument();
    const request = sent(realm, HOST_URL);

    request.finish(200);
    request.open("GET", OTHER_URL);
    request.send();
    request.finish(0);
    sent(realm, HOST_URL);

    assert.equal(realm.sends.length, 3, "a failure after the request moved to another host holds nothing");
  });

  test("keeps its memory to the document, and sets no page global", async () => {

    const realm = await newDocument();

    sent(realm, HOST_URL).finish(0);

    assert.deepEqual(Object.keys(realm.context).sort(), [ "Request", "URL", "XMLHttpRequest", "document", "fetch", "window" ],
      "the page's globals are the ones it started with");

    const next = await newDocument();

    sent(next, HOST_URL);

    assert.equal(next.sends.length, 1, "a new document gets its attempt again");
  });
});

describe("installAdRetryHold - fetch", () => {

  test("holds the next fetch after a rejection, which never settles, ignores its abort and calls native zero times", async () => {

    const realm = await newDocument();

    await fetched(realm, HOST_URL, rejecting);

    assert.equal(realm.fetches.length, 1, "precondition: the first attempt went out");

    const controller = new AbortController();
    const held = realm.fetch(HOST_URL, { signal: controller.signal });
    let settled = false;

    void held.then(() => { settled = true; }, () => { settled = true; });
    controller.abort();
    await immediate();

    assert.equal(settled, false, "the held fetch never settles, an abort included");
    assert.equal(realm.fetches.length, 1, "and calls native zero times");
  });

  for(const status of [ 404, 204, 500 ]) {

    test("holds after a fetch that resolves with status " + String(status), async () => {

      const realm = await newDocument();

      await fetched(realm, HOST_URL, answering(status));
      void realm.fetch(HOST_URL);

      assert.equal(realm.fetches.length, 1);
    });
  }

  for(const type of [ "opaque", "opaqueredirect" ]) {

    test("does not count a response of type " + type + ", which hides its status", async () => {

      const realm = await newDocument();

      await fetched(realm, HOST_URL, answering(0, type));
      await fetched(realm, HOST_URL, answering(200));

      assert.equal(realm.fetches.length, 2);
    });
  }

  test("keeps fetching the host after a 200, until a fetch fails", async () => {

    const realm = await newDocument();

    await fetched(realm, HOST_URL, answering(200));
    await fetched(realm, HOST_URL, answering(200));

    assert.equal(realm.fetches.length, 2, "every fetch after a success goes out");

    await fetched(realm, HOST_URL, rejecting);
    void realm.fetch(HOST_URL);

    assert.equal(realm.fetches.length, 3, "a later failure holds what follows");
  });

  test("reads a URL as the host's target", async () => {

    const realm = await newDocument();

    await fetched(realm, new URL(HOST_URL), rejecting);
    void realm.fetch(new URL(HOST_URL));

    assert.equal(realm.fetches.length, 1);
  });

  test("reads a Request as the host's target", async () => {

    const realm = await newDocument();

    await fetched(realm, new Request(HOST_URL), rejecting);
    void realm.fetch(new Request(HOST_URL));

    assert.equal(realm.fetches.length, 1);
  });

  test("reads a relative address against the document's base", async () => {

    const realm = await newDocument({ baseURI: "https://" + HOST + "/config/v3/" });

    await fetched(realm, "1018.json", rejecting);
    void realm.fetch("1018.json");

    assert.equal(realm.fetches.length, 1);
  });

  test("holds a fetch after an XMLHttpRequest to the host fails", async () => {

    const realm = await newDocument();

    sent(realm, HOST_URL).finish(0);
    void realm.fetch(HOST_URL);

    assert.equal(realm.fetches.length, 0);
  });

  test("holds an XMLHttpRequest after a fetch to the host fails", async () => {

    const realm = await newDocument();

    await fetched(realm, HOST_URL, rejecting);
    sent(realm, HOST_URL);

    assert.equal(realm.sends.length, 0);
  });

  for(const url of [ OTHER_URL, ...LOOKALIKE_URLS ]) {

    test("passes " + url + " through on a fetch, and its failure holds nothing", async () => {

      const realm = await newDocument();

      await fetched(realm, url, rejecting);
      await fetched(realm, url, answering(200));
      await fetched(realm, HOST_URL, answering(200));

      assert.equal(realm.fetches.length, 3);
    });
  }

  test("tracks each listed host on its own for a fetch, and passes another host after a failure", async () => {

    const realm = await newDocument({ hosts: [ HOST, SECOND_HOST ] });

    await fetched(realm, HOST_URL, rejecting);
    await fetched(realm, SECOND_URL, answering(200));
    await fetched(realm, OTHER_URL, answering(200));

    assert.equal(realm.fetches.length, 3, "the first host's failure holds neither the second listed host nor another host");

    await fetched(realm, SECOND_URL, answering(404));
    void realm.fetch(SECOND_URL);

    assert.equal(realm.fetches.length, 4, "and the second host holds on its own failure");
  });

  for(const url of [ HOST_URL, OTHER_URL ]) {

    test("hands native's own promise and its rejection to the caller at " + url + ", with no unhandled rejection", async () => {

      const restore = assertNoUnhandledRejections();
      const realm = await newDocument();
      const failure = new TypeError("Failed to fetch.");
      const answer = Promise.reject(failure);

      realm.answer = (): Promise<unknown> => answer;

      const returned = realm.fetch(url);

      assert.equal(returned, answer, "the caller gets native's promise itself");

      await assert.rejects(returned, (error: unknown) => error === failure, "the caller reads native's own rejection");
      await immediate();
      restore();
    });
  }

  test("raises no unhandled rejection for a listed host's caller that ignores the rejection", async () => {

    const restore = assertNoUnhandledRejections();
    const realm = await newDocument();

    realm.answer = rejecting;

    void realm.fetch(HOST_URL);
    await immediate();
    restore();
  });

  test("attaches no side chain to an unlisted host's promise, so its rejections report as native", async () => {

    // The promise's own then is the reading, because a real unhandled rejection would trip the test runner's own guard.
    const sideChainsAt = async (url: string): Promise<number> => {

      const realm = await newDocument();
      const answer = Promise.resolve({ status: 200, type: "basic" });
      const then = mock.method(answer, "then");

      realm.answer = (): Promise<unknown> => answer;

      void realm.fetch(url);

      return then.mock.callCount();
    };

    assert.equal(await sideChainsAt(HOST_URL), 1, "precondition: the reading sees a listed host's side chain");
    assert.equal(await sideChainsAt(OTHER_URL), 0);
  });

  test("hands an unparseable address to native, so a fetch answers with a promise and never throws", async () => {

    const realm = await newDocument({ baseURI: "about:blank" });
    const answer = Promise.resolve({ status: 200, type: "basic" });

    realm.answer = (): Promise<unknown> => answer;

    assert.equal(realm.fetch("relative.json"), answer, "the caller gets native's promise, with nothing thrown ahead of it");
    assert.equal(realm.fetches.length, 1, "and the address reached native");
  });

  test("holds the first retry of a caller that retries from its rejection handler", async () => {

    const realm = await newDocument();
    let retries = 0;

    realm.answer = rejecting;

    // The watch attaches ahead of the caller's handler, so the failure records before the handler retries.
    void realm.fetch(HOST_URL).catch((): void => {

      retries++;
      void realm.fetch(HOST_URL);
    });

    await immediate();

    assert.equal(retries, 1, "the handler retried");
    assert.equal(realm.fetches.length, 1, "and the retry is already held");
  });

  test("hands native fetch its receiver and exactly its caller's arguments", async () => {

    const realm = await newDocument();
    const receiver = {};
    const init = { method: "POST" };

    await Reflect.apply(realm.fetch, receiver, [ HOST_URL, init ]);

    assert.equal(realm.fetches.at(-1)?.self, receiver);
    assert.deepEqual(realm.fetches.at(-1)?.args, [ HOST_URL, init ]);

    await Reflect.apply(realm.fetch, receiver, [OTHER_URL]);

    assert.deepEqual(realm.fetches.at(-1)?.args, [OTHER_URL], "the argument count reaches the native call unchanged");
  });

  test("holds a fetch with the page's URL, Request and Promise globals undefined after the script", async () => {

    const realm = await newDocument();

    realm.context["URL"] = undefined;
    realm.context["Request"] = undefined;
    realm.context["Promise"] = undefined;

    await fetched(realm, new Request(HOST_URL), rejecting);

    const held = realm.fetch(new Request(HOST_URL));

    assert.equal(realm.fetches.length, 1, "the next fetch is held");
    assert.notEqual(held, undefined, "and answers with its promise");

    void realm.fetch(new URL(HOST_URL));

    assert.equal(realm.fetches.length, 1, "and a URL object reads the same way");
  });

  test("passes an object with its own toString unheld, running no conversion ahead of native", async () => {

    const realm = await newDocument();
    let conversions = 0;

    const target = {

      toString: (): string => {

        conversions++;

        return HOST_URL;
      }
    };

    await fetched(realm, target, rejecting);
    await fetched(realm, target, answering(200));

    assert.equal(realm.fetches.length, 2, "its failure holds nothing");
    assert.equal(conversions, 0, "and nothing here read it");
  });
});

describe("installAdRetryHold - registration", () => {

  test("registers one script, handed a list that includes the host", async () => {

    const fake = makeFakePage({ onEvaluateOnNewDocument: (call): void => { call.resolve({ identifier: "hold" }); } });

    await installAdRetryHold(fake.page);

    assert.equal(fake.newDocumentScripts.length, 1);
    assert.ok((firstOf(fake.newDocumentScripts, "the hold's script").args[1] as readonly string[]).includes(HOST));
  });

  test("resolves when the page refuses the registration", async () => {

    const refusing = makeFakePage({ onEvaluateOnNewDocument: (call): void => { call.reject(new Error("Target closed.")); } });

    await assert.doesNotReject(installAdRetryHold(refusing.page));
  });
});
