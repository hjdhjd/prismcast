/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * page.helpers.test.ts: Unit tests for the general Page double. The double's whole value is that calls stay open until the test settles them and that every
 * call is recorded with the clock value it was issued at, so those two properties plus the per-member handler contract are what these tests assert, beside the
 * reader that answers a double's loaded URLs and the capture of a script a registration hands the double.
 */

import { describe, test } from "node:test";
import { isDocumentReadinessRead, loadedUrlsOf, makeDocumentResponse, makeFakePage, makePageRequest, makePageResponse, registeredScript } from "./page.helpers.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { flushMicrotasks } from "./fn.helpers.ts";
import { reaffirmCaptureSurface } from "../browser/window/surfaceEmulation.ts";
import { waitForPage } from "../browser/page/pageWait.ts";

describe("makeFakePage", () => {

  test("holds an evaluate open until the test settles it, and records the call", async () => {

    const fake = makeFakePage();

    let settled = "pending";

    const call = fake.page.evaluate(() => 1).then((value) => { settled = "resolved:" + String(value); });

    await flushMicrotasks(5);

    assert.equal(settled, "pending", "an unanswered evaluate stays outstanding");
    assert.equal(fake.evaluations.length, 1, "the call was recorded");

    fake.evaluations[0]?.resolve(42);

    await call;

    assert.equal(settled, "resolved:42", "the recorded handle answers the outstanding call");
  });

  test("rejects an evaluate through the recorded handle", async () => {

    const fake = makeFakePage();

    const call = fake.page.evaluate(() => 1);

    fake.evaluations[0]?.reject(new Error("context gone"));

    await assert.rejects(call, /context gone/, "the rejection reaches the caller");
  });

  test("answers through a per-call handler, with the call's index", async () => {

    // The handler form is what a test uses when every call takes the same canned answer: it settles the call as it arrives, so production code never blocks.
    const fake = makeFakePage({ onEvaluate: (evaluation, index) => { evaluation.resolve(index); } });

    assert.equal(await fake.page.evaluate(() => 1), 0, "first call answered with its index");
    assert.equal(await fake.page.evaluate(() => 1), 1, "second call answered with its index");
    assert.equal(fake.evaluations.length, 2, "both calls recorded in issue order");
  });

  test("records the clock value each call was issued at", async (t) => {

    // The timestamp is what lets a test assert when production code chose to make a call rather than only how many it made.
    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ] });

    const fake = makeFakePage();

    void fake.page.evaluate(() => 1);

    t.mock.timers.tick(5000);

    void fake.page.evaluate(() => 1);

    assert.equal(fake.evaluations[0]?.at, 0, "first call stamped at the starting clock value");
    assert.equal(fake.evaluations[1]?.at, 5000, "second call stamped after the advance");
  });

  test("holds goto and waitForSelector open the same way", async () => {

    const fake = makeFakePage();

    const navigation = fake.page.goto("https://example.test/");
    const wait = fake.page.waitForSelector("video");

    assert.equal(fake.navigations.length, 1, "the navigation was recorded");
    assert.equal(fake.selectorWaits.length, 1, "the selector wait was recorded");

    fake.navigations[0]?.reject(new Error("navigation refused"));
    fake.selectorWaits[0]?.reject(new Error("no video"));

    await assert.rejects(navigation, /navigation refused/);
    await assert.rejects(wait, /no video/);
  });

  test("reports the configured url, frames, and browser pages, and follows setUrl and setClosed", async () => {

    const frame = { name: "child" };
    const other = { id: "other-page" };
    const fake = makeFakePage({ frames: [frame], pages: [other], url: "https://start.test/" });

    assert.equal(fake.page.url(), "https://start.test/", "the configured url is reported");
    assert.deepEqual(fake.page.frames(), [frame], "the configured frames are reported");
    assert.equal(fake.page.isClosed(), false, "a fresh double reports open");

    assert.deepEqual(await fake.page.browser().pages(), [other], "browser().pages() resolves with the configured list");

    fake.setUrl("https://moved.test/");
    fake.setClosed(true);
    fake.setBrowserConnected(false);

    assert.equal(fake.page.url(), "https://moved.test/", "setUrl takes effect");
    assert.equal(fake.page.isClosed(), true, "setClosed takes effect");
    assert.equal(fake.page.browser().connected, false, "setBrowserConnected takes effect");
  });

  test("defaults frames and browser pages to empty", async () => {

    // Boundary: the defaults must be safe for code that counts pages before and after a navigation, which is the shape recovery code uses, and for code that
    // ends its work once a page's browser reads gone.
    const fake = makeFakePage();

    assert.deepEqual(fake.page.frames(), [], "no frames by default");
    assert.deepEqual(await fake.page.browser().pages(), [], "no pages by default");
    assert.equal(fake.page.browser().connected, true, "the browser reads connected by default");
  });

  test("holds $eval, reload, and waitForFunction open the same way", async () => {

    // The three members a provider's own route into its site drives: clicking an element in page, reloading, and waiting on a condition the page has to reach.
    const fake = makeFakePage();

    const elementEvaluation = fake.page.$eval("a[href=\"/live\"]", (el: Element) => el.tagName);
    const reload = fake.page.reload();
    const functionWait = fake.page.waitForFunction(() => true);

    assert.equal(fake.elementEvaluations.length, 1, "the element evaluation was recorded");
    assert.equal(fake.reloads.length, 1, "the reload was recorded");
    assert.equal(fake.functionWaits.length, 1, "the function wait was recorded");

    fake.elementEvaluations[0]?.reject(new Error("no such element"));
    fake.reloads[0]?.reject(new Error("reload refused"));
    fake.functionWaits[0]?.reject(new Error("condition never met"));

    await assert.rejects(elementEvaluation, /no such element/);
    await assert.rejects(reload, /reload refused/);
    await assert.rejects(functionWait, /condition never met/);
  });

  test("holds a mouse click open the same way, and records the coordinates it was issued with", async () => {

    // The member a coordinate-click path drives: production code resolves an element's center and then clicks that point, so where the click landed is as much
    // of the observation as that one happened at all.
    const fake = makeFakePage();

    let settled = "pending";

    const click = fake.page.mouse.click(640, 40).then(() => { settled = "resolved"; });

    await flushMicrotasks(5);

    assert.equal(fake.mouseClicks.length, 1, "the click was recorded");
    assert.deepEqual(fake.mouseClicks[0]?.args, [ 640, 40 ], "carrying the coordinates it was issued with");
    assert.equal(settled, "pending", "an unanswered click stays outstanding");

    fake.mouseClicks[0].resolve(undefined);

    await click;

    assert.equal(settled, "resolved", "the recorded handle answers the outstanding call");
  });

  test("holds a keyboard sendCharacter open the same way, records the text it was issued with, and answers through its handler", async () => {

    // The member a text path drives: production code sends one insertion of text with no key pressed, so what was sent is as much of the observation as that a
    // send happened at all.
    const fake = makeFakePage();

    let settled = "pending";

    const send = fake.page.keyboard.sendCharacter("Stub Provider").then(() => { settled = "resolved"; });

    await flushMicrotasks(5);

    assert.equal(fake.sentCharacters.length, 1, "the send was recorded");
    assert.deepEqual(fake.sentCharacters[0]?.args, ["Stub Provider"], "carrying the text it was issued with");
    assert.equal(settled, "pending", "an unanswered send stays outstanding");

    fake.sentCharacters[0].resolve(undefined);

    await send;

    assert.equal(settled, "resolved", "the recorded handle answers the outstanding call");

    const indexes: number[] = [];
    const answered = makeFakePage({ onSendCharacter: (call, index): void => {

      indexes.push(index);
      call.resolve(undefined);
    } });

    await answered.page.keyboard.sendCharacter("Stub Provider");

    assert.deepEqual(indexes, [0], "the handler answered the send with its index");
    assert.equal(answered.sentCharacters.length, 1, "a send the handler answers is recorded as well");
  });

  test("reports one main frame whose url follows setUrl, and holds waitForFrame open the same way", async () => {

    /* A frame wait's predicate is handed frames and answers on their identity and their URL, so the double has to report one main frame rather than a fresh
     * object per call, and that frame has to carry whatever URL the page reports at the moment it is asked.
     */
    const fake = makeFakePage({ url: "https://hub.test/" });

    const frame = fake.page.mainFrame();

    assert.equal(fake.page.mainFrame(), frame, "the same main frame comes back every time it is asked for");
    assert.equal(frame.url(), "https://hub.test/", "the main frame carries the URL the page reports");

    fake.setUrl("https://hub.test/live");

    assert.equal(frame.url(), "https://hub.test/live", "and follows the page when it moves");

    let settled = "pending";

    const frameWait = fake.page.waitForFrame(() => true).catch((error: unknown) => { settled = "rejected:" + (error as Error).message; });

    await flushMicrotasks(5);

    assert.equal(fake.frameWaits.length, 1, "the frame wait was recorded");
    assert.equal(settled, "pending", "an unanswered frame wait stays outstanding");

    fake.frameWaits[0]?.reject(new Error("no frame reached the path"));

    await frameWait;

    assert.equal(settled, "rejected:no frame reached the path", "the recorded handle answers the outstanding call");
  });

  test("stamps each recorded call with the arguments it was issued with", async () => {

    // What a call asked for is as much of the observation as that it happened: a test asserting which URL was navigated to, or which selector was waited on,
    // reads it from here.
    const fake = makeFakePage();

    void fake.page.goto("https://stamped.test/live", { waitUntil: "networkidle2" });
    void fake.page.waitForSelector("#CHANNELS", { visible: true });

    assert.equal(fake.navigations[0]?.args[0], "https://stamped.test/live", "the navigation carries the URL it was issued with");
    assert.deepEqual(fake.navigations[0].args[1], { waitUntil: "networkidle2" }, "and the options object alongside it");
    assert.equal(fake.selectorWaits[0]?.args[0], "#CHANNELS", "the selector wait carries the selector it was issued with");
  });

  test("records an event listener registration and answers with the page", async () => {

    // Registration is synchronous and chainable on a real Page, so the double returns the page rather than a promise; production code that registers response
    // listeners before navigating depends on both halves.
    const fake = makeFakePage();

    const listener = (): void => { /* The listener is recorded, never invoked by this row. */ };
    const returned = fake.page.on("console", listener);

    assert.equal(fake.listeners.length, 1, "the registration was recorded");
    assert.equal(fake.listeners[0]?.event, "console", "under the event it was registered for");
    assert.equal(fake.listeners[0].listener, listener, "carrying the listener itself");
    assert.equal(returned, fake.page, "and the page comes back for chaining");
  });

  test("emits an event to the listeners registered for it, and a listener removed through off hears nothing after", async () => {

    // A walk registers its own listener and removes it when it ends, so the double has to deliver an event only to what is registered at the moment it fires.
    const fake = makeFakePage();
    const heard: string[] = [];
    const first = (value: unknown): void => { heard.push("first:" + String(value)); };
    const second = (value: unknown): void => { heard.push("second:" + String(value)); };

    fake.page.on("response", first);
    fake.page.on("response", second);
    fake.page.on("console", first);
    fake.emit("response", "a");

    assert.equal(fake.page.off("response", first), fake.page, "removal answers with the page for chaining");

    fake.emit("response", "b");

    assert.deepEqual(heard, [ "first:a", "second:a", "second:b" ], "each emission reached the response listeners registered at that moment, in order");
    assert.deepEqual(fake.listeners.map((registration) => registration.event), [ "response", "console" ], "and the removed registration is gone from the record");
  });

  test("holds a network-idle wait open the same way, answering through its handler", async () => {

    const fake = makeFakePage({ onWaitForNetworkIdle: (call, index) => { if(index === 1) { call.resolve(undefined); } } });
    const held = fake.page.waitForNetworkIdle({ idleTime: 500 });

    await fake.page.waitForNetworkIdle({ idleTime: 500 });

    assert.equal(fake.networkIdleWaits.length, 2, "both waits were recorded");
    assert.deepEqual(fake.networkIdleWaits[0]?.args, [{ idleTime: 500 }], "with the options each was issued with");

    // The first wait settles when the row settles it; a wait that ignored its handle would hold the row open until the runner's timeout failed it.
    fake.networkIdleWaits[0].resolve(undefined);

    await held;
  });

  test("lapses a network-idle wait left open at the timeout it names, and leaves one the row settles first alone", async (t) => {

    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const fake = makeFakePage();
    const lapses: unknown[] = [];

    fake.page.waitForNetworkIdle({ timeout: 3000 }).catch((error: unknown) => { lapses.push(error); });

    const settled = fake.page.waitForNetworkIdle({ timeout: 3000 });
    const untimed = fake.page.waitForNetworkIdle({ idleTime: 500 });

    fake.networkIdleWaits[1]?.resolve(undefined);
    t.mock.timers.tick(2999);
    await flushMicrotasks(5);

    assert.equal(lapses.length, 0, "an open wait holds until its timeout");

    t.mock.timers.tick(1);
    await flushMicrotasks(5);

    assert.equal((lapses[0] as Error).name, "TimeoutError", "and lapses there as Puppeteer's settle does, by the error's name");
    assert.equal((lapses[0] as Error).message, "Timed out after waiting 3000ms", "with Puppeteer's wording");
    assert.equal(await settled.then(() => "answered"), "answered", "a wait the row settled first keeps its answer");

    t.mock.timers.tick(60000);
    fake.networkIdleWaits[2]?.resolve(undefined);

    assert.equal(await untimed.then(() => "answered"), "answered", "and a wait that names no timeout never lapses");
  });

  test("commits a navigation as a navigation request then the main frame's framenavigated, on the URL it names", () => {

    const fake = makeFakePage();
    const heard: string[] = [];

    fake.page.on("request", (request: { isNavigationRequest: () => boolean; frame: () => unknown; url: () => string }) => {

      heard.push("request:" + String(request.isNavigationRequest()) + ":" + String(request.frame() === fake.page.mainFrame()) + ":" + request.url());
    });
    fake.page.on("framenavigated", (frame: unknown) => { heard.push("framenavigated:" + String(frame === fake.page.mainFrame()) + ":" + fake.page.url()); });

    fake.commitNavigation("https://next.test/guide");

    assert.deepEqual(heard, [ "request:true:true:https://next.test/guide", "framenavigated:true:https://next.test/guide" ],
      "the main frame's navigation request, then its framenavigated with the page on the new URL");
  });

  test("raises the main frame's lifecycle events as the page's own, and settles a goto only once every frame reported each event it waits for", async () => {

    const fake = makeFakePage({ childFrames: 1 });
    const heard: string[] = [];
    const child = fake.childFrames[0];
    let parsed = "pending";
    let loaded = "pending";

    fake.page.on("domcontentloaded", () => { heard.push("domcontentloaded"); });
    fake.page.on("load", () => { heard.push("load"); });

    void fake.page.goto("https://parsed.test/", { waitUntil: "domcontentloaded" }).then(() => { parsed = "resolved"; });
    void fake.page.goto("https://loaded.test/").then(() => { loaded = "resolved"; });

    assert.equal((fake.page.mainFrame() as { childFrames: () => unknown[] }).childFrames()[0], child, "the child frame hangs off the main frame");

    fake.reportLifecycle("domcontentloaded");
    await flushMicrotasks(5);

    assert.deepEqual(heard, ["domcontentloaded"], "the main frame's event is raised on the page");
    assert.equal(parsed, "pending", "a goto waiting for DOMContentLoaded holds while a child frame has not reported it");

    fake.reportLifecycle("domcontentloaded", child);
    fake.reportLifecycle("load", child);
    await flushMicrotasks(5);

    assert.deepEqual(heard, ["domcontentloaded"], "a child frame's events are raised on no page");
    assert.equal(parsed, "resolved", "the goto settles once every frame reported the event it waits for");
    assert.equal(loaded, "pending", "and a goto waiting for the load event, the default, holds until the main frame reports that too");

    fake.reportLifecycle("load");
    await flushMicrotasks(5);

    assert.equal(loaded, "resolved", "which settles it");
  });

  test("clears every frame's reported events when a navigation commits a new document", async () => {

    const fake = makeFakePage();
    let loaded = "pending";

    fake.reportLifecycle("load");
    fake.commitNavigation();
    void fake.page.reload({ waitUntil: "load" }).then(() => { loaded = "resolved"; });
    fake.reportLifecycle("domcontentloaded");
    await flushMicrotasks(5);

    assert.equal(loaded, "pending", "the previous document's load counts for nothing after the commit");

    fake.reportLifecycle("load");
    await flushMicrotasks(5);

    assert.equal(loaded, "resolved", "and the new document's own load settles the reload");
  });

  test("holds an evaluateOnNewDocument open the same way, and records the page function and arguments it was registered with", async () => {

    // A test that needs to run a new-document script against a document of its own reads the function and its arguments from here, and an install that awaits
    // the registration stays outstanding until the test answers it.
    const fake = makeFakePage();
    const script = (host: string): string => host;

    let settled = "pending";

    const registration = fake.page.evaluateOnNewDocument(script, "site.test").then(() => { settled = "resolved"; });

    await flushMicrotasks(5);

    assert.equal(fake.newDocumentScripts.length, 1, "the registration was recorded");
    assert.deepEqual(fake.newDocumentScripts[0]?.args, [ script, "site.test" ], "carrying the page function and the argument it was registered with");
    assert.equal(settled, "pending", "an unanswered registration stays outstanding");

    fake.newDocumentScripts[0].resolve({ identifier: "1" });

    await registration;

    assert.equal(settled, "resolved", "the recorded handle answers the outstanding registration");
  });

  test("answers an evaluateOnNewDocument through its handler with the script's identifier", async () => {

    // The handler form is what an install under test needs: Puppeteer resolves a registration with the script's identifier, and an install awaits it.
    const fake = makeFakePage({ onEvaluateOnNewDocument: (registration, index) => { registration.resolve({ identifier: "script-" + String(index) }); } });

    assert.deepEqual(await fake.page.evaluateOnNewDocument(() => 1), { identifier: "script-0" }, "first registration answered with its identifier");
    assert.deepEqual(await fake.page.evaluateOnNewDocument(() => 2), { identifier: "script-1" }, "second registration answered with its own");
    assert.equal(fake.newDocumentScripts.length, 2, "each registration recorded, in issue order");
  });

  test("answers createCDPSession with the configured session after a microtask yield, and refuses one when none is configured", async () => {

    // Code that opens a session beside the document awaits it before registering its handlers, so the double hands back the test's own session object, and only
    // after a yield, the boundary Puppeteer's wire roundtrip puts there. A double built without one refuses rather than answering a session that is not there.
    const session = { name: "test session" };
    const fake = makeFakePage({ cdpSession: session });

    let answered: unknown = "pending";

    const opening = fake.page.createCDPSession().then((value) => { answered = value; });

    await Promise.resolve();

    assert.equal(answered, "pending", "the session is not answered within the caller's own turn");

    await opening;

    assert.equal(answered, session, "the configured session is the one handed out");
    await assert.rejects(makeFakePage().page.createCDPSession(), /no CDP session/, "a double built without one refuses");
  });

  test("closes at once, records the clock's reading at each close, and reads closed after it, so a popup window is a second double", async () => {

    const clock = new TestClock(1000);
    const tab = makeFakePage({ clock });
    const popup = makeFakePage({ clock });
    const opened: unknown[] = [];

    tab.page.on("popup", (window: unknown): void => { opened.push(window); });
    tab.emit("popup", popup.page);

    assert.deepEqual(opened, [popup.page], "the window reaches the tab's popup listener as a page of its own");
    assert.equal(popup.page.isClosed(), false, "the window reads open until it is closed");

    clock.advance(250);
    await popup.page.close();

    assert.deepEqual(popup.closes, [1250], "the close is recorded with the clock's reading");
    assert.equal(popup.page.isClosed(), true, "the window reads closed after its close");
    assert.deepEqual(tab.closes, [], "closing the window leaves the tab open");
    assert.equal(tab.page.isClosed(), false, "the tab still reads open");
  });

  test("reports no viewport, as a page no emulation has declared a surface on, so the capture surface's re-affirm leaves it alone", async () => {

    const fake = makeFakePage();

    assert.equal(fake.page.viewport(), null, "the double reports no viewport");
    await assert.doesNotReject(reaffirmCaptureSurface(fake.page), "and the re-affirm returns at once, asking the page for nothing more");
  });

  test("builds a document response whose ok() follows the HTTP success range", async () => {

    // Both edges of the range, because code that branches on ok() is deciding whether a site answered at all - and a polarity that is wrong at 299 or at 300
    // sends every one of those decisions the wrong way.
    assert.equal(makeDocumentResponse(199).ok(), false, "a status below the success range is not ok");
    assert.equal(makeDocumentResponse(200).ok(), true, "the bottom of the success range is ok");
    assert.equal(makeDocumentResponse(299).ok(), true, "the top of the success range is ok");
    assert.equal(makeDocumentResponse(300).ok(), false, "a status above the success range is not ok");
    assert.equal(makeDocumentResponse(500).ok(), false, "a server error is not ok");
    assert.equal(makeDocumentResponse(500).status(), 500, "and the status is reported verbatim");
  });
});

describe("loadedUrlsOf", () => {

  test("reads the URL of every goto a double received, in issue order, without the options beside it", async () => {

    const fake = makeFakePage();

    assert.deepEqual(loadedUrlsOf(fake), [], "a double that loaded nothing reads an empty list");

    void fake.page.goto("https://first.test/", { waitUntil: "networkidle2" });
    void fake.page.goto("https://second.test/live");

    assert.deepEqual(loadedUrlsOf(fake), [ "https://first.test/", "https://second.test/live" ], "each load's URL, in the order the loads were issued");
  });
});

describe("registeredScript", () => {

  test("answers the first script a registration hands the page's evaluateOnNewDocument, once the registration settles", async () => {

    const first = (): void => undefined;
    const script = await registeredScript(async (page) => {

      await page.evaluateOnNewDocument(first);
      await page.evaluateOnNewDocument((): void => undefined);
    });

    assert.equal(script, first, "the first script registered, by identity");
  });
});

describe("makePageRequest", () => {

  test("reports the frame, the navigation flag, the resource type and the URL it was built with, and defaults each to a request no frame started", () => {

    // The frame is reported by identity, because the code under test tells a main-frame navigation apart by comparing it against the page's main frame.
    const fake = makeFakePage();
    const navigation = makePageRequest({ frame: fake.page.mainFrame(), navigation: true, resourceType: "document", url: "https://main.test/guide" });
    const plain = makePageRequest();

    assert.equal(navigation.frame(), fake.page.mainFrame(), "the frame it was built with, by identity");
    assert.equal(navigation.isNavigationRequest(), true, "a navigation when built as one");
    assert.equal(navigation.resourceType(), "document", "the resource type it was built with");
    assert.equal(navigation.url(), "https://main.test/guide", "and its URL verbatim");
    assert.equal(plain.frame(), null, "a request built with no frame reports none");
    assert.equal(plain.isNavigationRequest(), false, "and is no navigation");
    assert.equal(plain.resourceType(), "other", "the resource type Puppeteer reports for a request it cannot place");
    assert.equal(plain.url(), "https://page.helpers.test/request", "with the placeholder URL");
  });
});

describe("makePageResponse", () => {

  test("reports the method, the status, the URL and the body it was built with, defaults to an empty GET 200, and rejects the read of an unreadable body",
    async () => {

      const answer = makePageResponse({ body: "{\"ok\":true}", method: "POST", status: 403, url: "https://answer.test/api/state?client=case" });
      const plain = makePageResponse({ url: "https://answer.test/" });

      assert.equal(answer.request().method(), "POST", "the method of the request it answers");
      assert.equal(answer.status(), 403, "the status it was built with");
      assert.equal(answer.url(), "https://answer.test/api/state?client=case", "its URL verbatim");
      assert.equal(await answer.text(), "{\"ok\":true}", "and its body");
      assert.equal(plain.request().method(), "GET", "a response built with no method answers a GET");
      assert.equal(plain.status(), 200, "with a 200");
      assert.equal(await plain.text(), "", "and an empty body");
      await assert.rejects(makePageResponse({ body: null, url: "https://answer.test/" }).text(), /No resource/, "a body built as unreadable rejects its read");
    });
});

describe("the page wait's read of the document's readiness", () => {

  test("is recognized by its source, and the double answers it itself when asked, keeping it out of the evaluations a row scripts", async () => {

    // The read is the one the page wait issues, so the row runs a page wait on each double rather than restating the read's source.
    const answered = makeFakePage({ documentReadyState: "complete" });
    const recorded = makeFakePage();

    for(const fake of [ answered, recorded ]) {

      // eslint-disable-next-line no-await-in-loop -- Each double's wait runs in turn.
      await waitForPage({ ceilingMs: 1000, describe: "the test page", page: fake.page, ready: async (): Promise<string> => "ready", stallMs: 1000 });
    }

    void answered.page.evaluate((): number => 1);

    assert.equal(answered.evaluations.length, 1, "the double asked for an answer keeps the read out of its evaluations, recording every other");
    assert.equal(recorded.evaluations.length, 1, "and a double that was not records the read like any other evaluate");
    assert.equal(isDocumentReadinessRead(recorded.evaluations[0]?.args[0]), true, "which the predicate recognizes");
    assert.equal(isDocumentReadinessRead(answered.evaluations[0]?.args[0]), false, "and no other page function");
  });
});
