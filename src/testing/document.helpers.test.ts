/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * document.helpers.test.ts: Unit tests for the synthetic-DOM fixture helper. What earns coverage here is the global-slot discipline rather than happy-dom itself:
 * the helper mutates two process globals for the duration of a body, and a restore that misses either slot leaks a synthetic DOM into every suite that follows.
 * The top layer's showing assertion earns a row of its own, because every suite that raises a video reads the top layer through it, and an assertion that passed
 * a wrong list would weaken each of those rows at once. So does the shim's document exit, because the correction's rows read each exit off its record and each
 * exit the browser would refuse off its rejection.
 */
import { assertTopLayerShowing, installTopLayerShim, withDocument } from "./document.helpers.ts";
import { describe, test } from "node:test";
import type { Window } from "happy-dom";
import assert from "node:assert/strict";

// The two global slots the helper owns, reached through one typed view so the tests can read them without the DOM lib's non-optional declarations getting in the way.
const globalSlots = globalThis as { document?: unknown; window?: unknown };

describe("withDocument", () => {

  test("installs the document and the window on the globals and hands the window to the body", () => {

    // The reason the helper seeds both slots: a serialized in-page function reaches its DOM through the bare globals, so a body that reads either one must find the
    // fixture there. The body's window argument has to be the very object installed on the window slot, or a test seeding a page-side binding on it would be
    // decorating a different window than the function under test reads.
    const html = "<div id=\"fixture\">marker</div>";

    withDocument(html, (window) => {

      assert.ok(Object.is(globalSlots.document, window.document), "the document slot holds the fixture's document");
      assert.ok(Object.is(globalSlots.window, window), "the window slot holds the window handed to the body");
      assert.equal(window.document.body.innerHTML, html, "the fixture markup is the document body");
    });
  });

  test("deletes both slots when they were absent before the call", () => {

    // Deleting rather than assigning undefined is the contract: an assignment leaves the key present, and code that branches on `"document" in globalThis` - the
    // ordinary way to ask whether a DOM exists - would then take the DOM branch and read undefined.
    assert.equal("document" in globalSlots, false, "the document slot starts absent in a plain Node process");
    assert.equal("window" in globalSlots, false, "the window slot starts absent in a plain Node process");

    withDocument("<p>body</p>", () => undefined);

    assert.equal("document" in globalSlots, false, "the document slot is gone, not merely undefined");
    assert.equal("window" in globalSlots, false, "the window slot is gone, not merely undefined");
  });

  test("restores pre-existing slot values by identity rather than deleting them", () => {

    // A suite that installs its own DOM around a withDocument call must get that DOM back. Identity is what the assertion checks: an equal-but-different object would
    // mean the helper rebuilt the slot instead of putting the caller's own back.
    const priorDocument = { marker: "document" };
    const priorWindow = { marker: "window" };

    globalSlots.document = priorDocument;
    globalSlots.window = priorWindow;

    try {

      withDocument("<p>body</p>", () => undefined);

      assert.ok(Object.is(globalSlots.document, priorDocument), "the caller's document is back in its slot");
      assert.ok(Object.is(globalSlots.window, priorWindow), "the caller's window is back in its slot");
    } finally {

      delete globalSlots.document;
      delete globalSlots.window;
    }
  });

  test("restores both slots when the body throws, and propagates the throw", () => {

    // The restore lives in a finally for exactly this case. A failing assertion inside a fixture body is the common way a body throws, and a restore placed after
    // the call instead would leave the synthetic DOM installed for every test that follows the failure.
    assert.throws(() => withDocument("<p>body</p>", () => {

      throw new Error("body failed");
    }), /body failed/, "the body's error reaches the caller");

    assert.equal("document" in globalSlots, false, "the document slot was restored despite the throw");
    assert.equal("window" in globalSlots, false, "the window slot was restored despite the throw");
  });

  test("holds the document and window slots for an async body until it resolves, then restores them and passes the value through", async () => {

    // An in-page function an async body awaits, and the listeners and timers it arms, read the bare globals after the body's first await, so the slots have to
    // outlast the call and go back only once the body's promise settles. The body waits on a gate the row opens, so the row reads the slots while the body is
    // pending, and the body reads them again across its await.
    const entered = Promise.withResolvers<Window>();
    const released = Promise.withResolvers<string>();

    const settling = withDocument("<p>body</p>", async (window) => {

      entered.resolve(window);

      const value = await released.promise;

      assert.ok(Object.is(globalSlots.document, window.document), "the document slot still holds the fixture's document across the body's await");
      assert.ok(Object.is(globalSlots.window, window), "and the window slot its window");

      return value;
    });

    const fixture = await entered.promise;

    assert.ok(Object.is(globalSlots.document, fixture.document), "the document slot holds the fixture's document while the body is pending");
    assert.ok(Object.is(globalSlots.window, fixture), "and the window slot its window");

    released.resolve("value");

    assert.equal(await settling, "value", "the body's value reaches the caller");
    assert.equal("document" in globalSlots, false, "the document slot was restored once the body resolved");
    assert.equal("window" in globalSlots, false, "the window slot was restored once the body resolved");
  });

  test("holds the document and window slots for an async body until it rejects, then restores them and passes the rejection through", async () => {

    // A failing assertion after an await is the common way an async body rejects, and a restore that ran only when the body resolved would leave the synthetic
    // DOM installed for every test that follows the failure.
    const entered = Promise.withResolvers<Window>();
    const released = Promise.withResolvers<Error>();

    const settling = withDocument("<p>body</p>", async (window) => {

      entered.resolve(window);

      const failure = await released.promise;

      assert.ok(Object.is(globalSlots.document, window.document), "the document slot still holds the fixture's document across the body's await");
      assert.ok(Object.is(globalSlots.window, window), "and the window slot its window");

      throw failure;
    });

    const rejection = assert.rejects(settling, /body failed/, "the body's rejection reaches the caller");
    const fixture = await entered.promise;

    assert.ok(Object.is(globalSlots.document, fixture.document), "the document slot holds the fixture's document while the body is pending");
    assert.ok(Object.is(globalSlots.window, fixture), "and the window slot its window");

    released.resolve(new Error("body failed"));
    await rejection;

    assert.equal("document" in globalSlots, false, "the document slot was restored once the body rejected");
    assert.equal("window" in globalSlots, false, "the window slot was restored once the body rejected");
  });
});

describe("assertTopLayerShowing", () => {

  test("passes on the elements the top layer shows, and fails on a missing, an extra or a different element with the row's message and no element", () => {

    /* Each failure is read off the error itself: the row's message, word for word, and the boolean the assertion read in place of the elements. An error that
     * carried the elements would be formatted by the runner, and formatting a happy-dom element is what stalls a suite. The last case shows the right elements
     * in the wrong order, because the top layer's order is what puts one element above another.
     */
    withDocument("<video id=\"a\"></video><video id=\"b\"></video>", (window) => {

      const first = window.document.getElementById("a");
      const second = window.document.getElementById("b");

      assert.ok(first && second, "the fixture holds each video");

      const topLayer = installTopLayerShim(window, [ first, second ]);

      topLayer.showing.push(first);

      assert.doesNotThrow(() => assertTopLayerShowing(topLayer, [first], "the video shows"), "the element the top layer shows passes");

      for(const { expected, name, showing } of [

        { expected: [ first, second ], name: "a missing element", showing: [first] },
        { expected: [], name: "an extra element", showing: [first] },
        { expected: [second], name: "a different element", showing: [first] },
        { expected: [ second, first ], name: "the right elements in the wrong order", showing: [ first, second ] }
      ]) {

        topLayer.showing.splice(0, topLayer.showing.length, ...showing);

        assert.throws(() => assertTopLayerShowing(topLayer, expected, "the video shows"),
          (error: unknown): boolean => (error instanceof assert.AssertionError) && (error.message === "the video shows") && (error.actual === false),
          name + " fails with the row's message and the boolean alone");
      }

      topLayer.showing.splice(0, topLayer.showing.length, first, second);

      assert.doesNotThrow(() => assertTopLayerShowing(topLayer, [ first, second ], "the videos show"), "and the same elements in the order they show pass");
    });
  });
});

describe("installTopLayerShim", () => {

  test("exits the document's fullscreen element, shimmed or not, recording the exit with that element as its target and leaving nothing fullscreen", async () => {

    // The exit is called the way an in-page function calls it, through the bare document global. Every element comparison reads one boolean, so a failure
    // never formats an element.
    await withDocument("<div id=\"c\"><video id=\"v\" popover=\"manual\"></video></div>", async (window: Window): Promise<void> => {

      const video = window.document.getElementById("v");
      const container = window.document.getElementById("c");

      assert.ok(video && container, "the fixture holds the video and its container");

      const topLayer = installTopLayerShim(window, [video]);
      const exited = [ video, container ];

      topLayer.showing.push(video);
      topLayer.fullscreenElement = video;

      await document.exitFullscreen();

      assert.ok(Object.is(topLayer.fullscreenElement, null), "nothing is fullscreen once the document exits its shimmed video");

      topLayer.fullscreenElement = container;

      await document.exitFullscreen();

      assert.ok(Object.is(topLayer.fullscreenElement, null), "nor once it exits an element the shim does not answer for");
      assert.deepEqual(topLayer.calls.map(({ hadPopoverAttribute, method, showing }) => ({ hadPopoverAttribute, method, showing })), [
        { hadPopoverAttribute: true, method: "exitFullscreen", showing: true },
        { hadPopoverAttribute: false, method: "exitFullscreen", showing: false }
      ], "each exit is recorded with the popover state of the element it exited");
      assert.ok(topLayer.calls.every(({ target }, index) => Object.is(target, exited[index])), "and that element as its target");
      assertTopLayerShowing(topLayer, [video], "the exit leaves the top layer's popovers as they were");
    });
  });

  test("rejects an exit on a document holding no fullscreen element with a TypeError, and records nothing", async () => {

    await withDocument("<video id=\"v\"></video>", async (window: Window): Promise<void> => {

      const video = window.document.getElementById("v");

      assert.ok(video, "the fixture holds the video");

      const topLayer = installTopLayerShim(window, [video]);

      await assert.rejects(document.exitFullscreen(), TypeError, "the exit rejects as the browser's does");
      assert.equal(topLayer.calls.length, 0, "and no call is recorded, since the exit names no element");
    });
  });
});
