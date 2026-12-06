/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * static.test.ts: Unit tests for the content-hashed route in static.ts. Each row writes a compiled tree of its own into a temporary directory, points the route at
 * it through setStaticRoot, registers the route on an Express app listening on loopback and asks it for files: the page modules and shared files answer their
 * bytes under the current token with the module type and the immutable policy, everything else answers 404, the token follows the tree's paths and bytes alone,
 * and the snapshot holds what it read through a change beneath it, is read again after a failed load, and is dropped by setStaticRoot, which no load begun
 * before it can then replace or clear. Each file is served less its source map line, and the head tags name an entry's render-blocking module tag after a
 * preload link for each module of the graph its import lines reach.
 */

import { after, describe, test } from "node:test";
import { entryTags, moduleTag, setStaticRoot, setupStaticEndpoint, staticUrl } from "./static.ts";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import type { AddressInfo } from "node:net";
import assert from "node:assert/strict";
import { closeServer } from "../../testing.helpers.ts";
import { createHash } from "node:crypto";
import express from "express";
import http from "node:http";
import { once } from "node:events";
import os from "node:os";
import path from "node:path";

// The module type and the cache policy every served file answers with.
const MODULE_TYPE = "text/javascript; charset=utf-8";
const IMMUTABLE = "public, max-age=31536000, immutable";

// A compiled tree's files, by their path under the tree with forward slashes.
type TreeFiles = Readonly<Record<string, string>>;

// A tree holding a file of each served pattern, nested and not, and a file of each kind the route leaves alone.
const TREE: TreeFiles = {

  "debug.shared.js": "export const TOP = 1;\n",
  "routes/debug.shared.js": "export const ATTR = \"data-attr\";\n",
  "routes/plain.js": "export const PLAIN = true;\n",
  "webui/debug.js": "import { ATTR } from \"../routes/debug.shared.js\";\n",
  "webui/debug.js.map": "{}\n",
  "webui/kit/menu.js": "export const MENU = 1;\n"
};

// The files of TREE the route serves.
const SERVED = [ "debug.shared.js", "routes/debug.shared.js", "webui/debug.js", "webui/kit/menu.js" ];

// The trees the rows wrote, removed after the file.
const trees: string[] = [];

after(async () => {

  setStaticRoot();
  await Promise.all(trees.map(async (tree) => rm(tree, { force: true, recursive: true })));
});

/**
 * Writes files under a directory, making each file's folders.
 * @param root - The directory.
 * @param files - The files.
 */
async function writeTree(root: string, files: TreeFiles): Promise<void> {

  await Promise.all(Object.entries(files).map(async ([ file, text ]) => {

    await mkdir(path.dirname(path.join(root, file)), { recursive: true });
    await writeFile(path.join(root, file), text);
  }));
}

/**
 * Writes a compiled tree into a temporary directory the file removes after its rows.
 * @param files - The tree's files.
 * @returns The tree's directory.
 */
async function makeTree(files: TreeFiles): Promise<string> {

  const root = await mkdtemp(path.join(os.tmpdir(), "prismcast-static-test-"));

  trees.push(root);
  await writeTree(root, files);

  return root;
}

/**
 * Reads the token of the address staticUrl answers.
 * @returns The token.
 */
async function currentToken(): Promise<string> {

  return /^\/static\/([^/]+)\/webui\/debug\.js$/.exec(await staticUrl("webui/debug.js"))?.[1] ?? "";
}

/**
 * Reads the token of a tree, pointing the route at it.
 * @param files - The tree's files.
 * @returns The token.
 */
async function tokenOf(files: TreeFiles): Promise<string> {

  setStaticRoot(await makeTree(files));

  return currentToken();
}

/**
 * An app with the route registered, listening on loopback. Disposal closes the listener.
 */
interface StaticServer extends AsyncDisposable {

  readonly port: number;

  // Composes a full URL against the listener for a path starting with "/".
  readonly urlFor: (address: string) => string;
}

/**
 * Registers the route on a new app and listens on loopback. The registration begins the snapshot's load unless one stands.
 * @returns The server, which the caller binds with `await using`.
 */
async function serve(): Promise<StaticServer> {

  const app = express();

  setupStaticEndpoint(app);

  const server = app.listen(0, "127.0.0.1");

  await once(server, "listening");

  const { port } = server.address() as AddressInfo;

  return {

    port,
    urlFor: (address: string): string => "http://127.0.0.1:" + String(port) + address,

    async [Symbol.asyncDispose](): Promise<void> {

      await closeServer(server);
    }
  };
}

/**
 * Sends a GET with its path exactly as written, which fetch would normalize, and reads the answer's status.
 * @param port - The listener's port.
 * @param address - The request path.
 * @returns The status.
 */
async function rawStatus(port: number, address: string): Promise<number> {

  const { promise, reject, resolve } = Promise.withResolvers<number>();
  const request = http.get({ host: "127.0.0.1", path: address, port }, (res) => {

    res.resume();
    res.on("end", () => { resolve(res.statusCode ?? 0); });
  });

  request.on("error", reject);

  return promise;
}

describe("setupStaticEndpoint and staticUrl", () => {

  test("serves each page module and shared file at the address staticUrl names, with the module type and the immutable policy", async () => {

    setStaticRoot(await makeTree(TREE));

    await using server = await serve();

    const answers = await Promise.all(SERVED.map(async (file) => {

      const address = await staticUrl(file);
      const res = await fetch(server.urlFor(address));

      return { address, body: await res.text(), cache: res.headers.get("cache-control"), file, status: res.status, type: res.headers.get("content-type") };
    }));

    for(const { address, file, ...answer } of answers) {

      assert.match(address, /^\/static\/[0-9a-f]{16}\//, "the address opens with a 64-bit hexadecimal token: " + address);
      assert.deepEqual(answer, { body: TREE[file], cache: IMMUTABLE, status: 200, type: MODULE_TYPE }, file + " answers its bytes with its headers");
    }
  });

  test("answers 404 for a plain .js outside webui/, a .js.map and a path the tree lacks, under the current token", async () => {

    setStaticRoot(await makeTree(TREE));

    await using server = await serve();

    const token = await currentToken();
    const files = [ "routes/plain.js", "webui/debug.js.map", "webui/missing.js" ];
    const statuses = await Promise.all(files.map(async (file) => {

      const res = await fetch(server.urlFor("/static/" + token + "/" + file));

      await res.text();

      return [ file, res.status ];
    }));

    assert.deepEqual(statuses, files.map((file) => [ file, 404 ]), "no such file is served");
  });

  test("answers 404 for a known path under a token that is not the current one", async () => {

    setStaticRoot(await makeTree(TREE));

    await using server = await serve();

    const token = await currentToken();
    const stale = token.replace(/^./, (digit) => ((digit === "0") ? "1" : "0"));
    const res = await fetch(server.urlFor("/static/" + stale + "/webui/debug.js"));

    await res.text();
    assert.equal(res.status, 404);
  });

  test("answers 404 for a path through .. and for a segment holding an encoded slash", async () => {

    setStaticRoot(await makeTree(TREE));

    await using server = await serve();

    const token = await currentToken();

    assert.equal(await rawStatus(server.port, "/static/" + token + "/webui/debug.js"), 200, "precondition: the file answers at its own address");
    assert.equal(await rawStatus(server.port, "/static/" + token + "/webui/../webui/debug.js"), 404, "a path through .. is not served");
    assert.equal(await rawStatus(server.port, "/static/" + token + "/webui%2Fdebug.js"), 404, "a segment holding an encoded slash is not served");
  });

  test("the token is the first 64 bits of a SHA-256 over each sorted path, a NUL, its byte length, a NUL and its bytes", async () => {

    const files: TreeFiles = { "webui/b.js": "export const B = \"é\";\n", "webui/debug.js": "export {};\n", "webui/z/a.shared.js": "export const A = 1;\n" };
    const hash = createHash("sha256");

    for(const file of Object.keys(files).toSorted()) {

      const bytes = Buffer.from(files[file] ?? "");

      hash.update(file + "\0" + String(bytes.length) + "\0").update(bytes);
    }

    assert.equal(await tokenOf(files), hash.digest("hex").slice(0, 16));
  });

  test("an unchanged tree keeps its token, whichever directory holds it and however often it is read", async () => {

    const root = await makeTree(TREE);

    setStaticRoot(root);

    const first = await currentToken();
    const reread = await currentToken();

    // Naming the same tree again drops the snapshot, so the token below is read from the tree a second time.
    setStaticRoot(root);

    assert.deepEqual([ reread, await currentToken(), await tokenOf(TREE) ], [ first, first, first ]);
  });

  test("a changed byte, a renamed path and a boundary moved between two files each move the token", async () => {

    const base = await tokenOf({ "webui/a.js": "xy", "webui/debug.js": "z" });
    const variants = [

      await tokenOf({ "webui/a.js": "xY", "webui/debug.js": "z" }),
      await tokenOf({ "webui/c.js": "xy", "webui/debug.js": "z" }),
      await tokenOf({ "webui/a.js": "x", "webui/debug.js": "yz" })
    ];

    assert.equal(new Set([ base, ...variants ]).size, 4, "each variant's token differs from the base's and from every other's");
  });

  test("the snapshot holds the bytes it read when the tree changes beneath it, and its token with them", async () => {

    const root = await makeTree(TREE);

    setStaticRoot(root);

    await using server = await serve();

    const before = await staticUrl("webui/debug.js");

    await writeTree(root, { "webui/added.js": "export {};\n", "webui/debug.js": "export const CHANGED = true;\n" });

    const kept = await fetch(server.urlFor(before));
    const added = await fetch(server.urlFor(before.replace("debug.js", "added.js")));

    assert.deepEqual([ await kept.text(), added.status, await staticUrl("webui/debug.js") ], [ TREE["webui/debug.js"], 404, before ]);
    await added.text();
  });

  test("a second registration starts nothing while a snapshot stands, so every app serves the bytes the first read", async () => {

    const root = await makeTree(TREE);

    setStaticRoot(root);

    await using first = await serve();

    const address = await staticUrl("webui/debug.js");

    await writeTree(root, { "webui/debug.js": "export const CHANGED = true;\n" });

    await using second = await serve();

    const answers = await Promise.all([ first, second ].map(async (server) => (await fetch(server.urlFor(address))).text()));

    assert.deepEqual([ ...answers, await staticUrl("webui/debug.js") ], [ TREE["webui/debug.js"], TREE["webui/debug.js"], address ]);
  });

  test("a load that fails is not kept, so the route answers 404 and the next use reads the tree again", async () => {

    const root = path.join(await makeTree({}), "compiled");

    setStaticRoot(root);

    await using server = await serve();

    await assert.rejects(staticUrl("webui/debug.js"), { message: "The page modules under " + root + " could not be read." }, "a missing tree rejects");

    const failed = await fetch(server.urlFor("/static/0000000000000000/webui/debug.js"));

    await failed.text();
    assert.equal(failed.status, 404, "the route answers 404 while the tree is missing");

    await writeTree(root, TREE);

    const res = await fetch(server.urlFor(await staticUrl("webui/debug.js")));

    assert.deepEqual([ res.status, await res.text() ], [ 200, TREE["webui/debug.js"] ], "the tree is read again once it exists");
  });

  test("setStaticRoot drops the snapshot, and a load begun before it never becomes the snapshot", async () => {

    const earlier = await makeTree({ "webui/debug.js": "export const EARLY = 1;\n" });
    const later = await makeTree({ "webui/debug.js": "export const LATE = 1;\n" });

    // The earlier tree's load begins inside the first call and is still reading when the root moves, because nothing between them awaits.
    setStaticRoot(earlier);

    const early = currentToken();

    setStaticRoot(later);

    const late = await currentToken();

    assert.notEqual(await early, late, "precondition: the trees' tokens differ");
    assert.equal(await currentToken(), late, "the snapshot is the later tree's once the earlier load has settled");
  });

  test("a failed load overtaken by setStaticRoot leaves the later snapshot standing, whatever then changes beneath the later tree", async () => {

    const missing = path.join(await makeTree({}), "compiled");
    const later = await makeTree(TREE);

    // The missing tree's load begins inside the first call and the root moves before it can fail, because nothing between them awaits, so its failure arrives
    // while the later tree's load or snapshot stands. The rejection's assertion is taken at once, so the failure is handled whenever it arrives.
    setStaticRoot(missing);

    const failed = assert.rejects(staticUrl("webui/debug.js"), { message: "The page modules under " + missing + " could not be read." },
      "precondition: the missing tree's load fails");

    setStaticRoot(later);

    const token = await currentToken();

    await failed;
    await writeTree(later, { "webui/debug.js": "export const CHANGED = true;\n" });

    assert.equal(await currentToken(), token, "the later snapshot outlived the earlier load's failure, so the changed tree was not read again");
  });
});

describe("the served bytes and the head tags", () => {

  test("serves each file less the source map line the compiler ends it with, and takes the token over the bytes it serves", async () => {

    // A source map line anywhere but last is the file's own text, so the file is served whole.
    const mapped: TreeFiles = {

      "webui/debug.js": "export const A = 1;\n//# sourceMappingURL=debug.js.map\n",
      "webui/early.js": "//# sourceMappingURL=early.js.map\nexport const B = 1;\n"
    };

    setStaticRoot(await makeTree(mapped));

    await using server = await serve();

    const bodies = await Promise.all(Object.keys(mapped).map(async (file) => (await fetch(server.urlFor(await staticUrl(file)))).text()));
    const token = await currentToken();

    assert.deepEqual(bodies, [ "export const A = 1;\n", mapped["webui/early.js"] ], "the last line alone goes, the newline ahead of it kept");
    assert.equal(token, await tokenOf({ "webui/debug.js": "export const A = 1;\n", "webui/early.js": mapped["webui/early.js"] ?? "" }),
      "the token is the token of the tree as it is served");
  });

  test("entryTags names a preload link for each module the entry's static imports reach, the entry first, then the entry's render-blocking tag", async () => {

    /* The graph is read from each line form the compiler prints, each module once in the order a depth-first walk meets it, through a cycle too. A dynamic
     * import loads at run time and a bare specifier names no served file, so neither is an edge, and a file no edge reaches gets no link.
     */
    setStaticRoot(await makeTree({

      "routes/b.shared.js": "export const B = 1;\n",
      "webui/kit/a.js": "import { deep } from \"./deep.js\";\nexport const A = deep;\n",
      "webui/kit/deep.js": "import { A } from \"./a.js\";\nexport const deep = 1;\nexport const again = () => A;\n",
      "webui/kit/lazy.js": "export const LAZY = 1;\n",
      "webui/kit/side.js": "document.title = \"side\";\n",
      "webui/kit/star.js": "export const STAR = 1;\n",
      "webui/landing.js": "import { A } from \"./kit/a.js\";\nimport \"./kit/side.js\";\nimport express from \"express\";\n" +
        "export { B } from \"../routes/b.shared.js\";\nexport * from \"./kit/star.js\";\nexport const lazy = async () => import(\"./kit/lazy.js\");\n",
      "webui/unreached.js": "export const UNREACHED = 1;\n"
    }));

    const token = await currentToken();
    const at = (file: string): string => "/static/" + token + "/" + file;
    const graph = [ "webui/landing.js", "webui/kit/a.js", "webui/kit/deep.js", "webui/kit/side.js", "routes/b.shared.js", "webui/kit/star.js" ];

    assert.equal(await entryTags("webui/landing.js"), [ ...graph.map((file) => "<link href=\"" + at(file) + "\" rel=\"modulepreload\">"),
      "<script blocking=\"render\" src=\"" + at("webui/landing.js") + "\" type=\"module\"></script>" ].join("\n"));
  });

  test("entryTags names an entry the snapshot does not hold by its tag alone, without a throw", async () => {

    setStaticRoot(await makeTree(TREE));

    const token = await currentToken();

    assert.equal(await entryTags("webui/landing.js"), "<script blocking=\"render\" src=\"/static/" + token + "/webui/landing.js\" type=\"module\"></script>");
  });

  test("moduleTag writes a module's render-blocking tag with the attributes it is given after its own", async () => {

    setStaticRoot(await makeTree(TREE));

    const token = await currentToken();

    assert.equal(await moduleTag("webui/debug.js", { "data-pending-attribute": "data-pending", "data-ready-attribute": "data-ready" }),
      "<script blocking=\"render\" src=\"/static/" + token + "/webui/debug.js\" type=\"module\" data-pending-attribute=\"data-pending\" " +
      "data-ready-attribute=\"data-ready\"></script>");
  });
});
