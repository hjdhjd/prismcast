/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * harness.browser.ts: The real-browser check's own guarantees, held in the browser they protect: Chrome's launch writes its crash database under the temporary
 * home rather than under the user's own Chrome folder, and a page's request to any host but loopback's address fails inside Chrome.
 */

import { describe, test } from "node:test";
import { openRow, useChrome } from "./browser.helpers.ts";
import assert from "node:assert/strict";
import { existsSync } from "node:fs";
import path from "node:path";

const chrome = useChrome();

describe("the browser check's Chrome", () => {

  test("on macOS, the launch's crash database is under the temporary home", { skip: (process.platform === "darwin") ? false :
    "Chrome takes its home from CFFIXED_USER_HOME on macOS alone." }, () => {

    // Chrome opens its crash database as it starts, before the launch hands the browser back, so the file stands by the time the row reads it.
    const database = path.join(chrome().home, "Library", "Application Support", "Google", "Chrome", "Crashpad");

    assert.ok(existsSync(path.join(database, "settings.dat")), "the crash database's settings are under the temporary home, at " + database);
  });

  test("a page's request to another host fails inside Chrome, while the same request to the app's address answers", async () => {

    await using row = await openRow(chrome());

    await row.load("/health");

    /* The other host is localhost at the app's own port, a name the machine itself resolves to the app's listener, so the request would answer if Chrome made the
     * lookup: its failure is the resolver rule's alone, and nothing leaves the machine whatever the outcome. The page's policy refuses a fetch of another host
     * before any lookup, so the request is an image's, which the policy admits from any host, as it admits a service icon or a channel logo.
     */
    const request = async (url: string): Promise<string> => row.page.evaluate(async (target) => {

      const image = new Image();
      const { promise, resolve } = Promise.withResolvers<string>();

      image.addEventListener("load", () => { resolve("answered"); }, { once: true });
      image.addEventListener("error", () => { resolve("failed"); }, { once: true });
      image.src = target;

      return promise;
    }, url);
    const otherHost = "http://localhost:" + String(row.port) + "/logo.svg";

    assert.equal(await request(row.urlFor("/logo.svg")), "answered", "the request to the app's address answers");
    assert.equal(await request(otherHost), "failed", "the request to another host fails");
    assert.deepEqual(row.issues.failedRequests.filter(({ url }) => url === otherHost), [{ reason: "net::ERR_NAME_NOT_RESOLVED", url: otherHost }],
      "its lookup is the one that fails");
  });
});
