/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * assets.test.ts: Unit tests for the static asset routes in assets.ts. The single export setupAssetEndpoints registers a GET route for each fixed path - the
 * logo, the favicons, the Apple touch icons and the app icons under /icons/, each reading its file from the project root and caching it in memory, and the web
 * manifest the module composes from the app icon table and the theme's page background - and serves each with Cache-Control: no-cache, so each load
 * revalidates against the ETag Express sends. The tests spin up an ephemeral-port Express server, make real HTTP requests, and verify the response shape -
 * status, content-type, cache-control, and body, each file's body compared with its file on disk and the manifest's read as its fields - and that a request
 * sending the ETag back answers 304. The actual file presence depends on the project root containing the brand's assets, which are committed to the
 * repository. Every icon and manifest URL the page wrapper links and every URL the web manifest lists is fetched too, so neither can name a path no route serves.
 */

import { PAGE_BACKGROUND_TOKEN, themeColorHex } from "../kit/theme.ts";
import { after, before, describe, test } from "node:test";
import { dirname, join } from "node:path";
import type { AddressInfo } from "node:net";
import type { Server } from "node:http";
import assert from "node:assert/strict";
import { closeServer } from "../../testing.helpers.ts";
import express from "express";
import { fileURLToPath } from "node:url";
import { generatePageWrapper } from "../kit/pageWrapper.ts";
import { html } from "../../utils/index.ts";
import { readFile } from "node:fs/promises";
import { setupAssetEndpoints } from "./assets.ts";

// The project root, the parent of src/, where the served files are committed.
const PROJECT_ROOT = join(dirname(fileURLToPath(import.meta.url)), "..", "..", "..");

/**
 * Fetches a route and reads its answer whole.
 * @param url - The route's URL.
 * @returns The status, the Content-Type and the body's bytes.
 */
async function fetchAsset(url: string): Promise<{ body: Buffer; status: number; type: string | null }> {

  const res = await fetch(url);

  return { body: Buffer.from(await res.arrayBuffer()), status: res.status, type: res.headers.get("content-type") };
}

// makeServer spins up an Express app on an OS-assigned port and registers the asset routes.
function makeServer(): Promise<{ port: number; server: Server }> {

  const app = express();

  setupAssetEndpoints(app);

  return new Promise((resolve, reject) => {

    const server = app.listen(0, "127.0.0.1", () => {

      const address = server.address() as AddressInfo;

      resolve({ port: address.port, server });
    });

    server.on("error", reject);
  });
}

let sharedServer: Server;
let sharedPort = 0;

function urlFor(path: string): string {

  return "http://127.0.0.1:" + String(sharedPort) + path;
}

before(async () => {

  const created = await makeServer();

  sharedServer = created.server;
  sharedPort = created.port;
});

after(async () => {

  await closeServer(sharedServer);
});

describe("setupAssetEndpoints - GET /favicon.svg", () => {

  test("returns 200 with image/svg+xml when the file exists", async () => {

    // The repo root contains prismcast.svg, so the route reads it on first hit and caches it.
    const res = await fetch(urlFor("/favicon.svg"));

    assert.equal(res.status, 200);
    assert.equal(res.headers.get("content-type"), "image/svg+xml");

    const body = await res.text();

    assert.ok(body.length > 0, "body should be non-empty");
  });

  test("sends no-cache with an ETag, and a request sending the ETag back answers 304", async () => {

    // A browser revalidates its copy on each load, so a changed asset reaches the page on its next load, and an unchanged one costs a 304 with no body.
    const first = await fetch(urlFor("/favicon.svg"));

    // Drain the body so the connection can be reused (or torn down) cleanly.
    await first.text();

    const etag = first.headers.get("etag");

    assert.equal(first.headers.get("cache-control"), "no-cache", "each load revalidates");
    assert.ok(etag, "the answer carries an ETag");

    // fetch marks a conditional request no-cache unless it carries a Cache-Control of its own, and Express answers such a request whole, so the request sends the
    // max-age=0 a browser's reload sends.
    const revalidated = await fetch(urlFor("/favicon.svg"), { headers: { "Cache-Control": "max-age=0", "If-None-Match": etag } });

    assert.equal(revalidated.status, 304, "a request sending the ETag back answers 304");
    assert.equal((await revalidated.arrayBuffer()).byteLength, 0, "with no body");
  });

  test("serves the same content on a second request (cache hit)", async () => {

    // Boundary: the second request must produce identical content. A cache miss-on-every-request would still pass the status check above but would defeat the
    // caching guarantee; a content-mismatch would surface as a real bug.
    const a = await fetch(urlFor("/favicon.svg"));
    const aBody = await a.text();
    const b = await fetch(urlFor("/favicon.svg"));
    const bBody = await b.text();

    assert.equal(aBody, bBody, "two reads should return identical content");
  });
});

describe("setupAssetEndpoints - GET /favicon.png", () => {

  test("returns 200 with image/png, serving the brand's 32-pixel file", async () => {

    // A PNG's header chunk carries its width as a big-endian integer at byte 16, so the body is read for the 32-pixel size as well as for the file's bytes.
    const { body, status, type } = await fetchAsset(urlFor("/favicon.png"));

    assert.equal(status, 200);
    assert.equal(type, "image/png");
    assert.deepEqual(body, await readFile(join(PROJECT_ROOT, "prismcast-32.png")), "the body is prismcast-32.png");
    assert.equal(body.readUInt32BE(16), 32, "the icon is 32 pixels wide");
  });
});

describe("setupAssetEndpoints - GET /logo.png", () => {

  test("returns 200 with image/png, serving the full-size logo rather than the favicon's small file", async () => {

    const logo = await fetchAsset(urlFor("/logo.png"));
    const favicon = await fetchAsset(urlFor("/favicon.png"));

    assert.equal(logo.status, 200);
    assert.equal(logo.type, "image/png");
    assert.deepEqual(logo.body, await readFile(join(PROJECT_ROOT, "prismcast.png")), "the body is prismcast.png");
    assert.notDeepEqual(logo.body, favicon.body, "the logo and the favicon are different files");
  });
});

describe("setupAssetEndpoints - GET /logo.svg", () => {

  test("returns 200 with image/svg+xml (alias of favicon.svg from the same source file)", async () => {

    const res = await fetch(urlFor("/logo.svg"));

    assert.equal(res.status, 200);
    assert.equal(res.headers.get("content-type"), "image/svg+xml");
  });
});

describe("setupAssetEndpoints - the app icons and the web manifest", () => {

  test("each favicon, Apple touch icon and app icon serves its file with its Content-Type", async () => {

    // The site root's favicon and Apple touch icons and every /icons/ route read the icons folder.
    const appleTouch = [ "120x120", "152x152", "167x167", "180x180" ].map((size) => "apple-touch-icon-" + size + ".png");
    const icons = [ "favicon.ico", ...appleTouch, "favicon-192x192.png", "favicon-512x512.png", "icon-maskable-192x192.png", "icon-maskable-512x512.png",
      "icon-maskable.svg" ];
    const typeOf = (file: string): string => (file.endsWith(".ico") ? "image/x-icon" : (file.endsWith(".svg") ? "image/svg+xml" : "image/png"));
    const routes = [
      { file: "icons/favicon.ico", route: "/favicon.ico", type: "image/x-icon" },
      ...appleTouch.map((file) => ({ file: "icons/" + file, route: "/" + file, type: "image/png" })),
      ...icons.map((file) => ({ file: "icons/" + file, route: "/icons/" + file, type: typeOf(file) }))
    ];

    const answers = await Promise.all(routes.map(async (asset) => ({ ...asset, answer: await fetchAsset(urlFor(asset.route)),
      bytes: await readFile(join(PROJECT_ROOT, asset.file)) })));

    for(const { answer, bytes, file, route, type } of answers) {

      assert.equal(answer.status, 200, route + " answers");
      assert.equal(answer.type, type, route + " answers " + type);
      assert.deepEqual(answer.body, bytes, route + " serves " + file);
    }
  });

  test("the web manifest answers as itself with no-cache, names the app, opens at the site root, takes the page background's light color as its theme and " +
    "launch colors, lists only icons a route serves at its absolute path, each with its sizes and purpose, and answers 304 to its ETag", async () => {

    // A manifest states one color for each field, so each color reads the light mode's page background, and the page's theme-color tags give the window each mode's.
    const first = await fetch(urlFor("/manifest.webmanifest"));
    const manifest = JSON.parse(await first.text()) as {
      background_color: string; display: string; icons: { purpose: string; sizes: string; src: string; type: string }[]; name: string; scope: string;
      short_name: string; start_url: string; theme_color: string;
    };
    const color = themeColorHex(PAGE_BACKGROUND_TOKEN, "light");
    const etag = first.headers.get("etag");

    assert.deepEqual({ cache: first.headers.get("cache-control"), type: first.headers.get("content-type") }, { cache: "no-cache",
      type: "application/manifest+json" }, "the manifest answers as itself, revalidated on each load");
    assert.deepEqual({ background: manifest.background_color, display: manifest.display, name: manifest.name, scope: manifest.scope,
      shortName: manifest.short_name, startUrl: manifest.start_url, theme: manifest.theme_color }, { background: color, display: "standalone", name: "PrismCast",
      scope: "/", shortName: "PrismCast", startUrl: "/", theme: color }, "the manifest names the app, opens at the site root and takes the page's color");
    assert.deepEqual(manifest.icons, [
      { purpose: "any", sizes: "192x192", src: "/icons/favicon-192x192.png", type: "image/png" },
      { purpose: "any", sizes: "512x512", src: "/icons/favicon-512x512.png", type: "image/png" },
      { purpose: "maskable", sizes: "192x192", src: "/icons/icon-maskable-192x192.png", type: "image/png" },
      { purpose: "maskable", sizes: "512x512", src: "/icons/icon-maskable-512x512.png", type: "image/png" },
      { purpose: "maskable", sizes: "any", src: "/icons/icon-maskable.svg", type: "image/svg+xml" }
    ], "the manifest lists each installable app icon with its sizes and purpose");

    const answers = await Promise.all(manifest.icons.map(async (icon) => ({ answer: await fetchAsset(urlFor(icon.src)), icon })));

    for(const { answer, icon } of answers) {

      assert.match(icon.src, /^\/icons\//, icon.src + " is an absolute path under /icons/");
      assert.equal(answer.status, 200, icon.src + " answers");
      assert.equal(answer.type, icon.type, icon.src + " answers the type the manifest declares");
    }

    assert.ok(etag, "the answer carries an ETag");

    // fetch marks a conditional request no-cache unless it carries a Cache-Control of its own, so the request sends the max-age=0 a browser's reload sends.
    const revalidated = await fetch(urlFor("/manifest.webmanifest"), { headers: { "Cache-Control": "max-age=0", "If-None-Match": etag } });

    assert.equal(revalidated.status, 304, "a request sending the ETag back answers 304");
    assert.equal((await revalidated.arrayBuffer()).byteLength, 0, "with no body");
  });

  test("every icon and manifest URL the page wrapper links answers", async () => {

    // The stylesheet link is the stylesheet route's to answer, so the icon and manifest links alone are read here.
    const hrefs = Array.from(generatePageWrapper("T", "/styles/0123456789abcdef/page.css", html()).matchAll(/<link rel="(?!stylesheet")[^"]+"[^>]*href="([^"]+)"/g),
      ([ , href = "" ]) => href);
    const answers = await Promise.all(hrefs.map(async (href) => ({ href, status: (await fetchAsset(urlFor(href))).status })));

    assert.ok(hrefs.length > 0, "the page links icons");
    assert.deepEqual(answers.filter(({ status }) => status !== 200), [], "every linked URL answers");
  });
});

describe("setupAssetEndpoints - 404 routes", () => {

  test("returns 404 for an unregistered asset path", async () => {

    // Negative test: only the routes setupAssetEndpoints registers respond; anything else falls through to Express's default 404. The default sends "Cannot GET /path"
    // with status 404; we just check the status to avoid coupling to the exact message.
    const res = await fetch(urlFor("/no-such-asset.png"));

    assert.equal(res.status, 404);

    // Drain body so the connection can be reused.
    await res.text();
  });

  test("returns 404 for an encoded path out of the icons folder, because each route serves one fixed file", async () => {

    // Express decodes %2F in a route parameter, so a parameter route joining its value to the icons folder would reach any file in the project root. No route takes
    // a parameter, so the encoded traversal matches nothing.
    const res = await fetch(urlFor("/icons/..%2Fpackage.json"));

    assert.equal(res.status, 404);
    await res.text();
  });
});
