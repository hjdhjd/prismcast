/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * stylesheet.test.ts: Unit tests for the stylesheet route in stylesheet.ts. The landing and debug pages are rendered through their routes on an Express app
 * listening on loopback beside the stylesheet route, and each page's linked sheet is asked for at the address the page names and under another version: each
 * answers the current sheet as CSS, under the long-lived policy at the current version and no-cache at any other, and the version a page names is a hash of its
 * sheet's text, the same across renders and moved by a changed text.
 */

import { after, before, describe, test } from "node:test";
import type { AddressInfo } from "node:net";
import { IMMUTABLE } from "./static.ts";
import type { Server } from "node:http";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { closeServer } from "../../testing.helpers.ts";
import { composeSheet } from "../styles/sheets.ts";
import express from "express";
import { once } from "node:events";
import { setupDebugEndpoint } from "./debug.ts";
import { setupRootEndpoint } from "../root/landing.ts";
import { setupStylesheetEndpoint } from "./stylesheet.ts";
import { useHealthStoreOnClock } from "../../config/services/health/healthFile.helpers.ts";

// The pages that link a sheet, each by its address and the name its sheet's address carries.
const PAGES = [ { name: "landing", page: "/" }, { name: "debug", page: "/debug" } ];

// A sheet's address, capturing its version and its name.
const SHEET_ADDRESS = /^\/styles\/([0-9a-f]+)\/([a-z]+)\.css$/;

describe("the stylesheet route", () => {

  let disposeHealthStore: () => Promise<void>;
  let server: Server;
  let port = 0;

  /**
   * Fetches an address from the listener.
   * @param address - The address, starting with "/".
   * @returns The response.
   */
  const get = async (address: string): Promise<Response> => fetch("http://127.0.0.1:" + String(port) + address);

  /**
   * Renders a page and reads the address of the one stylesheet its head links.
   * @param page - The page's address.
   * @returns The sheet's address.
   */
  const linkedSheet = async (page: string): Promise<string> => {

    const html = await (await get(page)).text();
    const links = Array.from(html.slice(0, html.indexOf("</head>")).matchAll(/<link rel="stylesheet" href="([^"]+)">/g), ([ , href = "" ]) => href);

    assert.equal(links.length, 1, page + " links one stylesheet in its head");

    return links[0] ?? "";
  };

  before(async () => {

    // The landing page's render reads the health store for its login alert, so the store is established on a test clock over a temporary data directory.
    disposeHealthStore = await useHealthStoreOnClock(new TestClock(1700000000000));

    const app = express();

    setupRootEndpoint(app);
    setupDebugEndpoint(app);
    setupStylesheetEndpoint(app);
    server = app.listen(0, "127.0.0.1");
    await once(server, "listening");
    port = (server.address() as AddressInfo).port;
  });

  after(async () => {

    await closeServer(server);
    await disposeHealthStore();
  });

  test("each page's sheet answers as CSS at the address the page names, under the long-lived policy, and under another version with no-cache", async () => {

    await Promise.all(PAGES.map(async ({ name, page }) => {

      const address = await linkedSheet(page);
      const [ , version = "", sheet = "" ] = SHEET_ADDRESS.exec(address) ?? [];

      assert.equal(sheet, name, page + " links its own sheet, at " + address);

      // Another version is the current one with its first digit changed.
      const [ current, other ] = await Promise.all([ get(address), get("/styles/" + (version.startsWith("0") ? "1" : "0") + version.slice(1) + "/" + name + ".css") ]);
      const [ currentText, otherText ] = await Promise.all([ current.text(), other.text() ]);

      assert.equal(current.status, 200, "the current version answers");
      assert.equal(current.headers.get("content-type"), "text/css; charset=utf-8", "as CSS");
      assert.equal(current.headers.get("cache-control"), IMMUTABLE, "under the policy the module files take");
      assert.ok(currentText.includes("--surface-page"), "with the sheet's text, the theme's declarations among it");
      assert.equal(other.status, 200, "another version answers too");
      assert.equal(other.headers.get("content-type"), "text/css; charset=utf-8", "as CSS");
      assert.equal(other.headers.get("cache-control"), "no-cache", "under no-cache, so no browser keeps it at that address");
      assert.equal(otherText, currentText, "with the current sheet's bytes");
    }));
  });

  test("the version each page names is a hash of its sheet's text, the same across two renders and moved by a changed text", async () => {

    await Promise.all(PAGES.map(async ({ page }) => {

      const [ address, again ] = await Promise.all([ linkedSheet(page), linkedSheet(page) ]);
      const [ , version = "" ] = SHEET_ADDRESS.exec(address) ?? [];
      const text = await (await get(address)).text();

      assert.equal(again, address, page + " names the same address at its next render");
      assert.equal(version, composeSheet([text]).version, page + " names the hash of the sheet's text");
      assert.notEqual(composeSheet([text + "\n.changed { color: inherit; }"]).version, version, "a changed text moves the version");
    }));
  });
});
