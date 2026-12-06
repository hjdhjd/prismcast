/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * policy.browser.ts: The protective headers in the installed Google Chrome, each read as the refusal a person is owed. Markup that reaches the landing page with a
 * script, a handler or a style written in it does nothing, and the page reports each refusal; the page shown in a frame of another page shows none of itself; an
 * image asked of another host carries no referrer while the page's own request carries its address; and a JSON answer of the page's own origin named as a
 * script never runs. The plants' row takes the refusals it causes from the row's record and reads each, and every other row takes nothing from it, so the
 * record's judgment at each row's disposal holds that row to causing no refusal the record hears. The frame row's guard is the frame's markup and its origin.
 */

import { describe, test } from "node:test";
import { openRow, useChrome } from "./browser.helpers.ts";
import assert from "node:assert/strict";

const chrome = useChrome();

// How long a row waits for the page to report the refusals it plants. Chrome reports each within a moment; a page under no policy reports none, so the wait ends
// at this bound and the row reads what ran.
const REPORT_WAIT_MS = 2000;

// An image of another host, the kind a service icon or a channel logo is. The tier's resolver fails its lookup, so its request leaves nothing on the network.
const OTHER_HOST_IMAGE = "https://icons.example/logo.png";

// The channel list's address, a JSON answer of the page's own origin, which the JSON row's precondition reads and its script names.
const JSON_ADDRESS = "/channels";

describe("the page's protective headers in Chrome", () => {

  test("a script element given text, a handler attribute fired by a click and a style attribute set through setAttribute do nothing on the landing page, and " +
    "each is reported under its directive", async () => {

    await using row = await openRow(chrome());

    await row.load("/");

    // The refusal each plant draws, in the order the row plants them, on the landing page.
    const refusals = [ "script-src-elem", "script-src-attr", "style-src-attr" ].map((directive) => ({ blocked: "inline", directive, document: row.urlFor("/") }));

    /* Each plant is how markup a name or a logo address carried would reach the page: a script element created and given text, since one placed through markup
     * never runs under any policy, a handler attribute fired by a click, and a style attribute. The row's own listener counts the refusals the page reports, and
     * the record's listener, installed as the document was created, hears each first, so each is in the record by the time the page answers.
     */
    const planted = await row.page.evaluate(async (expected, waitMs) => {

      const { promise, resolve } = Promise.withResolvers<undefined>();
      let reported = 0;

      document.addEventListener("securitypolicyviolation", () => {

        reported++;

        if(reported === expected) {

          resolve(undefined);
        }
      });
      setTimeout(resolve, waitMs);

      const marks = window as unknown as { plantedHandlerRan?: boolean; plantedScriptRan?: boolean };
      const script = document.createElement("script");
      const target = document.body.appendChild(document.createElement("span"));
      const styled = document.body.appendChild(document.createElement("span"));

      script.textContent = "window.plantedScriptRan = true;";
      document.head.append(script);
      target.setAttribute("onclick", "window.plantedHandlerRan = true;");
      target.click();
      styled.setAttribute("style", "color: rgb(1, 2, 3);");

      await promise;

      const reading = { color: getComputedStyle(styled).color === "rgb(1, 2, 3)", handler: marks.plantedHandlerRan === true, script: marks.plantedScriptRan === true };

      script.remove();
      target.remove();
      styled.remove();

      return reading;
    }, refusals.length, REPORT_WAIT_MS);

    assert.deepEqual(planted, { color: false, handler: false, script: false }, "the planted script and handler never run, and the planted style never applies");
    assert.deepEqual(row.takeViolations(), refusals, "the page reports each refusal under its directive");
  });

  test("the landing page named as the source of a frame in a page of another origin shows none of its markup", async () => {

    await using row = await openRow(chrome());

    // The holding page is a blank document, whose origin is its own, so the frame asks for the landing page across origins as a page on another site would.
    await row.page.setContent("<!DOCTYPE html><html><head><title>Another origin</title></head><body><iframe src=\"" + row.urlFor("/") + "\"></iframe></body></html>",
      { waitUntil: "load" });

    const frame = row.page.frames().find((each) => each !== row.page.mainFrame());

    assert.ok(frame, "precondition: the holding page holds the frame");
    // The frame's document is read by its markup and its origin: a refused frame holds Chrome's own error page, whose origin is none of the app's.
    assert.deepEqual({ markup: await frame.evaluate(() => document.querySelector("[role=\"tablist\"]") !== null), origin: URL.parse(frame.url())?.origin === row.origin },
      { markup: false, origin: false }, "the frame shows none of the landing page");
  });

  test("an image asked of another host carries no referrer, and a request of the page's own carries the page's address", async () => {

    await using row = await openRow(chrome());

    await row.load("/");

    const foreign = row.page.waitForRequest(OTHER_HOST_IMAGE);
    const own = row.page.waitForRequest(row.urlFor("/health"));

    await row.page.evaluate(async (image) => {

      new Image().src = image;
      await fetch("/health");
    }, OTHER_HOST_IMAGE);

    // Chrome reports a request that carries no referrer with an empty one.
    assert.deepEqual({ foreign: (await foreign).headers()["referer"] ?? "", own: (await own).headers()["referer"] ?? "" }, { foreign: "", own: row.urlFor("/") },
      "an icon's or a logo's host never learns the instance's address, and the page's own requests keep it");
  });

  test("a JSON answer of the page's own origin named as a script's source never runs: the script reports its error, never its load", async () => {

    await using row = await openRow(chrome());

    await row.load("/");

    /* The channel list holds every channel's name, the text a page that ran its own origin's answers as script would run. A script's error also fires for a
     * missing route or a refusal, so the same page read first requires the one address the script names to answer a JSON answer, its media type whatever
     * parameters follow it, and the script is appended only once it does, so its error reads a refused JSON answer and never a missing one.
     */
    const { answer, outcome } = await row.page.evaluate(async (address) => {

      const response = await fetch(address);
      const read = { status: response.status, type: response.headers.get("content-type")?.split(";")[0]?.trim() ?? "" };

      if((read.status !== 200) || (read.type !== "application/json")) {

        return { answer: read, outcome: "" };
      }

      const script = document.createElement("script");
      const { promise, resolve } = Promise.withResolvers<string>();

      script.addEventListener("load", () => { resolve("load"); }, { once: true });
      script.addEventListener("error", () => { resolve("error"); }, { once: true });
      script.src = address;
      document.head.append(script);

      return { answer: read, outcome: await promise };
    }, JSON_ADDRESS);

    assert.deepEqual(answer, { status: 200, type: "application/json" }, "precondition: the channel list's address answers its JSON");
    assert.equal(outcome, "error", "the answer is refused as a script");
  });
});
