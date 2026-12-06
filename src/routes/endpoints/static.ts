/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * static.ts: The content-hashed route for the compiled page modules and shared files, and the addresses and module tags a page's head names them by.
 */

import { html, joinMarkup, serializeAttrs } from "../../utils/rules/markup.shared.ts";
import { join, posix, relative, sep } from "node:path";
import { readFile, readdir } from "node:fs/promises";
import type { Express } from "express";
import type { Markup } from "../../utils/rules/markup.shared.ts";
import type { Nullable } from "../../types/index.ts";
import { createHash } from "node:crypto";
import { fileURLToPath } from "node:url";

/* This module serves the code the browser runs as files: every compiled page module, a .js file under webui/, and every compiled shared file, a file anywhere
 * named *.shared.js, each at /static/<token>/<path> under the compiled tree, where the token is a hash of every served file's path and bytes. A page names its
 * modules in its head through entryTags and moduleTag, so a changed byte in any served file moves every address, and each answer carries a year-long immutable
 * cache policy: a browser fetches a module once per token and never asks again. The pages that name a token send no-cache, so a page never outlives the token it
 * names.
 *
 * The files are read into memory once, as one snapshot, and a request is a lookup in it, so no request path reaches the filesystem. The snapshot's load begins
 * when the route registers, so a server holds the bytes it started beside through any rebuild of the tree beneath it, and the page's tags and the route read the
 * same snapshot, so a page never names bytes the route stopped serving. The load is the module's, started once and shared: requests arriving during the load share
 * it, and a second registration starts nothing while a snapshot or a load stands, because the test harness registers the routes once per app it boots, many
 * times in one process. A load that fails, a missing tree included, is not kept, so the next use reads again.
 *
 * Each file is served less the source map line the compiler ends it with, because the route serves no map and the maps name sources the package does not ship,
 * so an open DevTools would ask for one missing map a module. The load also reads each module's graph from its import lines, so a page names every module its
 * entry reaches in preload links ahead of the entry's tag, and a first visit fetches the whole graph in one round rather than one round an import's depth.
 *
 * The compiled tree is the directory two levels above this module's own, dist/ in production. A harness points setStaticRoot elsewhere, which drops the snapshot, and a
 * load begun before it never becomes the snapshot.
 */

/**
 * The served files, each module's graph and the token every address carries.
 */
interface Snapshot {

  // Each served file's bytes as the route serves them, keyed by its path under the compiled tree with forward slashes, in sorted order.
  readonly files: ReadonlyMap<string, Buffer>;

  // Each served file's graph: the file and every served file its static imports reach, directly or through another, in the order a depth-first walk meets them.
  readonly graphs: ReadonlyMap<string, readonly string[]>;

  // The first 64 bits of the snapshot's hash, in hexadecimal.
  readonly token: string;
}

// The compiled tree a server runs beside: the directory two levels above this module's own.
const DEFAULT_STATIC_ROOT = fileURLToPath(new URL("../..", import.meta.url));

// The cache policy of every module answer, and of the stylesheet route's answer at a sheet's current address. Each address changes with its bytes, so a browser
// keeps what it fetched for as long as it likes.
export const IMMUTABLE = "public, max-age=31536000, immutable";

// Every module a page names in its head, each by its path under the compiled tree: the landing page's load guard and entry, and the debug page's entry. The
// routes that write the pages' heads name their modules through it, and the rows that judge the browser's code read from it the modules each page loads.
export const PAGE_ENTRIES = { debug: "webui/debug.js", landing: "webui/landing.js", loadGuard: "webui/loadGuard.js" } as const;

// The separator the token's hash writes between a file's path, its byte length and its bytes, which no path or decimal length holds.
const NUL = "\0";

// The opening of the source map line the compiler writes last in every module it emits.
const SOURCE_MAP_LINE = "\n//# sourceMappingURL=";

/* A static edge of a compiled module, one to a line and at the line's start, in each form the compiler prints: import ... from "x", import "x", export ...
 * from "x" and export * from "x". The compiler prints every static import whole on one line and elides the type-only ones, so these lines are the module's whole
 * graph, and a dynamic import, which loads at run time, is no edge.
 */
const STATIC_EDGE = /^(?:import|export)\s(?:[^"\n]*\sfrom\s)?"([^"\n]+)";?$/gmu;

let staticRoot = DEFAULT_STATIC_ROOT;

// The snapshot, or the load that reads it: pending while the load reads, fulfilled with the snapshot once it has, and null while neither stands.
let snapshot: Nullable<Promise<Snapshot>> = null;

/**
 * Tells whether a path under the compiled tree is a served file: a page module under webui/ or a shared file anywhere.
 * @param path - The path, with forward slashes.
 * @returns True when the route serves the file.
 */
function isServed(path: string): boolean {

  return (path.startsWith("webui/") && path.endsWith(".js")) || path.endsWith(".shared.js");
}

/**
 * Cuts the source map line off the end of a compiled file, the newline ahead of it kept. A file that does not end with one is answered as it is.
 * @param bytes - The file's bytes as the compiler wrote them.
 * @returns The bytes the route serves.
 */
function withoutSourceMap(bytes: Buffer): Buffer {

  const at = bytes.lastIndexOf(SOURCE_MAP_LINE);

  if(at === -1) {

    return bytes;
  }

  // The line is the file's last, so no newline follows it but the file's own final one.
  const next = bytes.indexOf("\n", at + 1);

  if((next !== -1) && (next !== (bytes.length - 1))) {

    return bytes;
  }

  return bytes.subarray(0, at + 1);
}

/**
 * Reads each served file's static edges and walks them into each file's graph.
 * @param files - The served files.
 * @returns Each file's graph, the file first and then each file it reaches in the order a depth-first walk meets them.
 */
function readGraphs(files: ReadonlyMap<string, Buffer>): Map<string, readonly string[]> {

  // Each file's static edges that resolve to a served file, a relative specifier resolved against the file's own folder.
  const edges = new Map(Array.from(files, ([ path, bytes ]) => [ path, Array.from(bytes.toString("utf8").matchAll(STATIC_EDGE), ([ , specifier = "" ]) => specifier)
    .filter((specifier) => specifier.startsWith(".")).map((specifier) => posix.join(posix.dirname(path), specifier)).filter((target) => files.has(target)) ]));

  return new Map(Array.from(files.keys(), (path) => {

    const graph = new Set<string>();
    const walk = (file: string): void => {

      if(graph.has(file)) {

        return;
      }

      graph.add(file);

      for(const target of edges.get(file) ?? []) {

        walk(target);
      }
    };

    walk(path);

    return [ path, Array.from(graph) ];
  }));
}

/**
 * Reads every served file under a compiled tree, less its source map line, and hashes them into a snapshot with each file's graph. The token's hash takes each
 * file in sorted order of its path, writing the path, a NUL byte, the served file's byte length, a NUL byte and its served bytes, so a changed byte, a renamed path
 * and a boundary moved between two files each change it.
 * @param root - The compiled tree.
 * @returns The snapshot.
 * @throws An Error naming the tree when it cannot be read, its cause the read's own error.
 */
async function readSnapshot(root: string): Promise<Snapshot> {

  try {

    const entries = await readdir(root, { recursive: true, withFileTypes: true });
    const paths = entries.filter((entry) => entry.isFile()).map((entry) => relative(root, join(entry.parentPath, entry.name)).split(sep).join("/"))
      .filter(isServed).toSorted();
    const files = new Map(await Promise.all(paths.map(async (path): Promise<[ string, Buffer ]> => [ path, withoutSourceMap(await readFile(join(root, path))) ])));
    const hash = createHash("sha256");

    for(const [ path, bytes ] of files) {

      hash.update(path + NUL + String(bytes.length) + NUL).update(bytes);
    }

    return { files, graphs: readGraphs(files), token: hash.digest("hex").slice(0, 16) };
  } catch(error) {

    throw new Error("The page modules under " + root + " could not be read.", { cause: error });
  }
}

/**
 * Answers the snapshot, beginning its load when none stands. The answer is the load's own promise rather than a fresh chain over it, so the rejection handler
 * attached here covers a load no caller awaits, as the registration's is.
 * @returns The snapshot, which rejects when its load fails.
 */
function currentSnapshot(): Promise<Snapshot> {

  if(snapshot) {

    return snapshot;
  }

  const load = readSnapshot(staticRoot);

  snapshot = load;

  // A failed load is not kept, so the next use reads again. A load setStaticRoot has since dropped is not the one standing, so it stays dropped.
  void load.catch(() => {

    if(snapshot === load) {

      snapshot = null;
    }
  });

  return load;
}

/**
 * Names the compiled tree the route serves and drops the snapshot, so the next use reads the named tree. A load begun before the call never becomes the snapshot.
 * @param root - The compiled tree. Defaults to the directory two levels above this module's own, dist/ in production.
 */
export function setStaticRoot(root: string = DEFAULT_STATIC_ROOT): void {

  staticRoot = root;
  snapshot = null;
}

/**
 * Composes the address the route serves a compiled file at under a token, the one place every address the page names is written.
 * @param token - The snapshot's token.
 * @param path - The file's path under the compiled tree, with forward slashes.
 * @returns The address, /static/<token>/<path>.
 */
function addressUnder(token: string, path: string): string {

  return "/static/" + token + "/" + path;
}

/**
 * Resolves the address the route serves a compiled file at, under the snapshot's token.
 * @param path - The file's path under the compiled tree, with forward slashes, such as "webui/debug.js".
 * @returns The address, /static/<token>/<path>.
 * @throws The load's error when the snapshot cannot be read.
 */
export async function staticUrl(path: string): Promise<string> {

  return addressUnder((await currentSnapshot()).token, path);
}

/**
 * Builds the module tag a page's head names a page module in. The tag blocks the page's first paint until the module has run, and a module tag is deferred, so it
 * runs once the page has parsed, in document order with the page's other module tags, and never async.
 * @param path - The module's path under the compiled tree, with forward slashes, such as "webui/debug.js".
 * @param attributes - The attributes the tag carries beside its own, each a name and a value.
 * @returns The tag.
 * @throws The load's error when the snapshot cannot be read.
 */
export async function moduleTag(path: string, attributes: Readonly<Record<string, string>> = {}): Promise<Markup> {

  return scriptTag((await currentSnapshot()).token, path, attributes);
}

/**
 * Writes the module tag of moduleTag under a token, so an entry's links and its tag read one snapshot.
 * @param token - The snapshot's token.
 * @param path - The module's path under the compiled tree.
 * @param attributes - The attributes the tag carries beside its own.
 * @returns The tag.
 */
function scriptTag(token: string, path: string, attributes: Readonly<Record<string, string>>): Markup {

  return html("<script", serializeAttrs({ blocking: "render", src: addressUnder(token, path), type: "module", ...attributes }), "></script>");
}

/**
 * Builds the head tags that run a page's entry: a modulepreload link for each module of the entry's graph, then the entry's module tag, so a first visit fetches
 * every module the entry reaches at once rather than one import depth at a time. An entry the snapshot does not hold gets its tag and no link, because the tiers
 * that run from source serve a tree holding no compiled module, and there the tag names the entry the DOM tier imports from its source.
 * @param entry - The entry's path under the compiled tree, with forward slashes, such as "webui/debug.js".
 * @returns The links and the tag, one to a line.
 * @throws The load's error when the snapshot cannot be read.
 */
export async function entryTags(entry: string): Promise<Markup> {

  const { graphs, token } = await currentSnapshot();
  const links = (graphs.get(entry) ?? []).map((path) => html("<link", serializeAttrs({ href: addressUnder(token, path), rel: "modulepreload" }), ">"));

  return joinMarkup([ ...links, scriptTag(token, entry, {}) ], "\n");
}

/**
 * Registers the route that serves the compiled page modules and shared files, and begins the snapshot's load unless a snapshot or a load already stands.
 * @param app - The Express application.
 */
export function setupStaticEndpoint(app: Express): void {

  void currentSnapshot();

  /* A current token and a known path answer the file's bytes, and anything else answers 404: a stale token, a path the snapshot does not hold, and a path with a
   * segment holding a slash. Express decodes each segment, so an encoded slash arrives inside one, and the check keeps it from joining into a served path. A
   * snapshot whose load fails answers 404 too, and the next request reads again.
   */
  app.get("/static/:token/*path", async (req, res): Promise<void> => {

    const current = await currentSnapshot().catch(() => null);
    const segments = req.params.path;
    const bytes = ((current?.token === req.params.token) && !segments.some((segment) => segment.includes("/"))) ? current.files.get(segments.join("/")) : undefined;

    if(bytes === undefined) {

      res.status(404).send("Not found");

      return;
    }

    res.setHeader("Content-Type", "text/javascript; charset=utf-8");
    res.setHeader("Cache-Control", IMMUTABLE);
    res.send(bytes);
  });
}
