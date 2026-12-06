/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * savedLogin.test.ts: Unit tests for the ask of Chrome for a page's saved login in savedLogin.ts. The rows drive askChromeForSavedLogin through its public
 * signature on a page double whose evaluate runs the page function it is handed in the test process, against a synthetic happy-dom document, and settles with
 * what that function settles with, as Puppeteer's evaluate does. One row rebuilds the function from its source text first, which is what Puppeteer sends Chrome,
 * so a page function that reached outside its own body would fail there.
 *
 * withDocument installs the document and its window. The page function also reads HTMLInputElement and Event, which Node lacks or holds its own of, and
 * navigator.credentials, which Node's navigator lacks, so withLoginPage installs the first two from the fixture's window for a row's duration and a row installs
 * a stand-in for Chrome's credential API that records each request and answers as the row says. A row that installs none runs on a page with no
 * navigator.credentials, as an insecure page is. The stand-in goes onto Node's own navigator rather than replacing it, because replacing Node's navigator for a
 * row stalls the test runner once the row ends.
 */

import type { SavedLoginAnswer, SavedLoginFields } from "./savedLogin.ts";
import { describe, test } from "node:test";
import { makeFakePage, withDocument } from "../../../testing.helpers.ts";
import type { FakePage } from "../../../testing.helpers.ts";
import type { Nullable } from "../../../types/index.ts";
import type { Window } from "happy-dom";
import { askChromeForSavedLogin } from "./savedLogin.ts";
import assert from "node:assert/strict";
import { runInThisContext } from "node:vm";

// The login Chrome saved for the fixture page, shaped as the password credential Chrome resolves an ask with.
const SAVED_LOGIN = { id: "viewer@example.com", password: "correct-horse-battery", type: "password" };

// The attempt's combined deadline-and-shutdown signal, which no row aborts because the ask makes no wait of its own.
const SIGNAL = new AbortController().signal;

// The events a filled field raises, by their type and the flags its listeners' propagation depends on: the input event composed as a native one is, the change
// event confined to the root holding the field.
const FILL_EVENTS = [ { bubbles: true, composed: true, type: "input" }, { bubbles: true, composed: false, type: "change" } ];

/**
 * One event a target heard, by its type and the flags its propagation depends on.
 */
interface HeardEvent {

  readonly bubbles: boolean;
  readonly composed: boolean;
  readonly type: string;
}

/**
 * Runs a row against fixture markup under the page globals a real page supplies, restoring each as the row settles.
 * @param html - The fixture markup.
 * @param body - The row, receiving the window backing the fixture.
 * @returns What the row returns.
 */
async function withLoginPage<T>(html: string, body: (window: Window) => Promise<T>): Promise<T> {

  return withDocument(html, async (window) => {

    const nodeEvent = globalThis.Event;

    Object.defineProperty(globalThis, "Event", { configurable: true, value: window.Event, writable: true });
    Object.defineProperty(globalThis, "HTMLInputElement", { configurable: true, value: window.HTMLInputElement, writable: true });

    try {

      return await body(window);
    } finally {

      Reflect.deleteProperty(navigator, "credentials");
      Reflect.deleteProperty(globalThis, "HTMLInputElement");
      Object.defineProperty(globalThis, "Event", { value: nodeEvent });
    }
  });
}

/**
 * Installs a stand-in for Chrome's credential API on the page, answering each ask through the row's answer and recording the request it was made with.
 * @param answer - What the ask settles with.
 * @returns The requests the stand-in received, in issue order.
 */
function installCredentials(answer: () => Promise<unknown>): unknown[] {

  const requests: unknown[] = [];

  Object.defineProperty(navigator, "credentials", { configurable: true, value: { get: async (request: unknown): Promise<unknown> => {

    requests.push(request);

    return answer();
  } } });

  return requests;
}

/**
 * Builds the attempt's page double, whose evaluate runs the page function it is handed with the arguments it is handed and settles with what the function
 * settles with.
 * @param fromSource - Whether evaluate rebuilds the page function from its source text before running it, as Puppeteer's evaluate in Chrome does.
 * @returns The page double.
 */
function makeAskPage(fromSource = false): FakePage {

  return makeFakePage({

    onEvaluate: (call): void => {

      const [ handed, ...args ] = call.args as [ (...args: unknown[]) => Promise<unknown>, ...unknown[] ];
      const pageFunction = fromSource ? runInThisContext("(" + String(handed) + ")") as typeof handed : handed;

      pageFunction(...args).then(call.resolve, call.reject);
    }
  });
}

/**
 * Records each input and change event a target hears.
 * @param target - The field, or the document a composed event reaches.
 * @returns The events heard, in the order they arrived.
 */
function recordFillEvents(target: EventTarget): HeardEvent[] {

  const heard: HeardEvent[] = [];

  for(const type of [ "input", "change" ]) {

    target.addEventListener(type, (event) => { heard.push({ bubbles: event.bubbles, composed: event.composed, type: event.type }); });
  }

  return heard;
}

/**
 * Answers the field of the given id in a document or shadow root, asserting the fixture holds it.
 * @param root - The document or shadow root holding the field.
 * @param id - The field's id.
 * @returns The field.
 */
function field(root: Document | ShadowRoot, id: string): HTMLInputElement {

  const input = root.querySelector<HTMLInputElement>("#" + id);

  assert.ok(input, "the fixture holds #" + id);

  return input;
}

describe("askChromeForSavedLogin - a filled login", () => {

  test("asks Chrome silently for a password credential, fills both fields it was handed, and answers filled", async () => {

    await withLoginPage("<form><input id=\"u\" type=\"email\"><input id=\"p\" type=\"password\"></form>", async () => {

      const requests = installCredentials(async () => SAVED_LOGIN);
      const usernameEvents = recordFillEvents(field(document, "u"));
      const passwordEvents = recordFillEvents(field(document, "p"));

      assert.equal(await askChromeForSavedLogin(makeAskPage().page, { password: "#p", username: "#u" }, SIGNAL), "filled", "the answer");
      assert.deepEqual(requests, [{ mediation: "silent", password: true }], "one silent ask, for a password credential alone");
      assert.equal(field(document, "u").value, SAVED_LOGIN.id, "the username field holds the login's username");
      assert.equal(field(document, "p").value, SAVED_LOGIN.password, "the password field holds the login's password");
      assert.deepEqual(usernameEvents, FILL_EVENTS, "the username field raised the events typing raises");
      assert.deepEqual(passwordEvents, FILL_EVENTS, "the password field raised the events typing raises");
      assert.equal(document.activeElement?.id, "p", "the last field filled holds the focus");
    });
  });

  const singleFields: readonly { fields: SavedLoginFields; filled: string; name: string; untouched: string; value: string }[] = [

    { fields: { password: "#p", username: null }, filled: "p", name: "the password alone on a page whose read found no username field", untouched: "u",
      value: SAVED_LOGIN.password },
    { fields: { password: null, username: "#u" }, filled: "u", name: "the username alone on a page whose read found no password field", untouched: "p",
      value: SAVED_LOGIN.id }
  ];

  for(const row of singleFields) {

    test("fills " + row.name, async () => {

      await withLoginPage("<form><input id=\"u\" type=\"text\"><input id=\"p\" type=\"password\"></form>", async () => {

        installCredentials(async () => SAVED_LOGIN);

        assert.equal(await askChromeForSavedLogin(makeAskPage().page, row.fields, SIGNAL), "filled", "the answer");
        assert.equal(field(document, row.filled).value, row.value, "the field it was handed holds its half of the login");
        assert.equal(field(document, row.untouched).value, "", "the field it was not handed stays empty");
      });
    });
  }

  test("finds fields inside nested open shadow roots, and the input event alone reaches a listener outside them", async () => {

    await withLoginPage("<div id=\"outer\"></div>", async () => {

      const innerHost = document.createElement("div");
      const innerRoot = innerHost.attachShadow({ mode: "open" });

      innerRoot.innerHTML = "<form><input id=\"email\" type=\"email\"><input id=\"pw\" type=\"password\"></form>";
      field(document, "outer").attachShadow({ mode: "open" }).append(innerHost);
      installCredentials(async () => SAVED_LOGIN);

      const documentEvents = recordFillEvents(document);

      assert.equal(await askChromeForSavedLogin(makeAskPage().page, { password: "#pw", username: "#email" }, SIGNAL), "filled", "the answer");
      assert.equal(field(innerRoot, "email").value, SAVED_LOGIN.id, "the username field inside the shadow root holds the login's username");
      assert.equal(field(innerRoot, "pw").value, SAVED_LOGIN.password, "the password field inside the shadow root holds the login's password");
      assert.deepEqual(documentEvents.map((event) => event.type), [ "input", "input" ], "the document heard each field's input event and neither change event");
    });
  });

  test("sets each value through HTMLInputElement's own setter, past a framework's wrapper on the field's value property", async () => {

    await withLoginPage("<form><input id=\"p\" type=\"password\"></form>", async (window) => {

      const input = field(document, "p");
      const native = Object.getOwnPropertyDescriptor(window.HTMLInputElement.prototype, "value");
      const wrapped: unknown[] = [];

      // The wrapper a framework such as React puts on a controlled field: it records each value set through the field's own value property.
      Object.defineProperty(input, "value", { configurable: true, get: (): unknown => native?.get?.call(input), set: (value: unknown): void => {

        wrapped.push(value);
        native?.set?.call(input, value);
      } });
      installCredentials(async () => SAVED_LOGIN);

      assert.equal(await askChromeForSavedLogin(makeAskPage().page, { password: "#p", username: null }, SIGNAL), "filled", "the answer");
      assert.equal(input.value, SAVED_LOGIN.password, "the field holds the login's password");
      assert.deepEqual(wrapped, [], "no value went through the wrapper, so the framework sees the input event's value as new");
    });
  });
});

describe("askChromeForSavedLogin - no login to fill", () => {

  const stops: readonly { answer: SavedLoginAnswer; name: string; reply: Nullable<() => Promise<unknown>> }[] = [

    { answer: "noSavedLogin", name: "Chrome answers the ask with no login", reply: async (): Promise<unknown> => null },
    { answer: "unavailable", name: "Chrome rejects the ask", reply: async (): Promise<unknown> => Promise.reject(new Error("A request is already pending.")) },
    { answer: "unavailable", name: "the page has no navigator.credentials", reply: null }
  ];

  for(const row of stops) {

    test("answers " + row.answer + " and fills nothing when " + row.name, async () => {

      await withLoginPage("<form><input id=\"u\" type=\"email\"><input id=\"p\" type=\"password\"></form>", async () => {

        if(row.reply) {

          installCredentials(row.reply);
        }

        assert.equal(await askChromeForSavedLogin(makeAskPage().page, { password: "#p", username: "#u" }, SIGNAL), row.answer, "the answer");
        assert.deepEqual([ field(document, "u").value, field(document, "p").value ], [ "", "" ], "both fields stay empty");
      });
    });
  }

  test("rejects without asking Chrome when a field its read tagged is no longer on the page", async () => {

    await withLoginPage("<form><input id=\"u\" type=\"email\"></form>", async () => {

      const requests = installCredentials(async () => SAVED_LOGIN);

      await assert.rejects(askChromeForSavedLogin(makeAskPage().page, { password: "#p", username: "#u" }, SIGNAL),
        { message: "A login field the page read tagged is no longer on the page." }, "the ask rejects");
      assert.equal(requests.length, 0, "Chrome was never asked");
      assert.equal(field(document, "u").value, "", "the field still on the page stays empty");
    });
  });
});

describe("askChromeForSavedLogin - the page boundary", () => {

  test("hands the page the field selectors alone, and its page function runs from its own source text as Puppeteer sends it", async () => {

    await withLoginPage("<form><input id=\"u\" type=\"email\"><input id=\"p\" type=\"password\"></form>", async () => {

      const fields: SavedLoginFields = { password: "#p", username: "#u" };
      const fake = makeAskPage(true);

      installCredentials(async () => SAVED_LOGIN);

      assert.equal(await askChromeForSavedLogin(fake.page, fields, SIGNAL), "filled", "the answer, the one value that crosses back from the page");
      assert.deepEqual(fake.evaluations.map((call) => call.args.slice(1)), [[fields]], "one evaluate, handed the field selectors and nothing else");
      assert.deepEqual([ field(document, "u").value, field(document, "p").value ], [ SAVED_LOGIN.id, SAVED_LOGIN.password ], "both fields hold the login");
    });
  });
});
