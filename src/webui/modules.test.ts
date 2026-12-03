/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * modules.test.ts: Holds the import graph of the code the browser runs free of cycles. A page module only defines and an entry runs, and features reach a lower
 * module through a handler they register rather than an import, so a cycle is a design fault rather than a load-order detail: a module that evaluates before
 * the one it reads would read bindings that do not exist yet. The row reads the value imports of every page module under src/webui/ and every shared file with
 * the TypeScript parser, a type-only import leaving no edge because it is erased from the shipped code, and walks the graph, naming a cycle's files. The walker
 * is proven first on a fixture pair that import each other.
 *
 * The same graph holds the layers, each module importing its own layer and the layers below it, and is the graph the static route reads from the compiled
 * modules' import lines to name an entry's preload links, which a row holds by compiling every module as the build does and reading each entry's links.
 */
import { describe, test } from "node:test";
import { entryTags, setStaticRoot } from "../routes/static.ts";
import { importGraph, reachable, readBrowserModules } from "./browserModules.helpers.ts";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import assert from "node:assert/strict";
import os from "node:os";
import path from "node:path";
import ts from "typescript";

// The landing page's entry and its load guard, each by its path under the source root.
const LANDING_ENTRY = path.join("webui", "landing.ts");
const LOAD_GUARD = path.join("webui", "loadGuard.ts");

// Every module a page names in its head.
const ENTRIES = [ LANDING_ENTRY, path.join("webui", "debug.ts"), LOAD_GUARD ];

// The options the row compiles each module under: the build's erasure of types and its rewrite of each relative specifier to the compiled file.
const COMPILE_OPTIONS: ts.CompilerOptions = {

  module: ts.ModuleKind.ESNext,
  rewriteRelativeImportExtensions: true,
  sourceMap: true,
  target: ts.ScriptTarget.ES2024,
  verbatimModuleSyntax: true
};

/* The page's layers, lowest first, each the folders under src/webui/ it holds: the kit, then the tabs and the log viewer, the Services tab, the features of the
 * channels, configuration and Help tabs and the header's flows, then the status display. A shared file stands below them all, and a module at the top of
 * src/webui/, an entry or what only an entry imports, stands above them all. A feature reaches a module above its own through a handler it registers or one an
 * entry hands it, never an import.
 */
const LAYERS: readonly (readonly string[])[] = [ ["kit"], [ "logs", "tabs" ], ["services"], [ "channels", "help", "profiles", "settings", "system" ], ["status"] ];

/**
 * Reads the layer a module stands in.
 * @param file - The module's path under the source root.
 * @returns The layer, 0 for a shared file and one past the highest folder layer for a module at the top of src/webui/.
 * @throws An Error naming the module when it stands in a folder under src/webui/ that no layer holds.
 */
function layerOf(file: string): number {

  if(file.endsWith(".shared.ts")) {

    return 0;
  }

  const [ , folder, name ] = file.split(path.sep);

  if(name === undefined) {

    return LAYERS.length + 1;
  }

  const layer = LAYERS.findIndex((folders) => folders.includes(folder ?? ""));

  if(layer === -1) {

    throw new Error("The page module " + file + " stands in a folder no layer holds.");
  }

  return layer + 1;
}

/**
 * Lists every import that reaches a module of a higher layer than its importer's.
 * @param graph - Each module's imports, by path.
 * @returns Each such import as "importer -> imported", sorted.
 */
function importsUpALayer(graph: ReadonlyMap<string, readonly string[]>): string[] {

  return Array.from(graph).flatMap(([ file, targets ]) => targets.filter((target) => layerOf(target) > layerOf(file)).map((target) => file + " -> " + target))
    .toSorted();
}

/**
 * Finds a cycle in an import graph by a depth-first walk from each module in turn.
 * @param graph - Each module's imports, by path.
 * @returns The files of the first cycle met, opening and closing with the same file, or null when the graph has none.
 */
function findCycle(graph: ReadonlyMap<string, readonly string[]>): string[] | null {

  // The modules whose every import the walk has followed, and the path the walk is on.
  const finished = new Set<string>();
  const trail: string[] = [];

  const walk = (file: string): string[] | null => {

    const onTrail = trail.indexOf(file);

    if(onTrail !== -1) {

      return [ ...trail.slice(onTrail), file ];
    }

    if(finished.has(file)) {

      return null;
    }

    trail.push(file);

    for(const target of graph.get(file) ?? []) {

      const cycle = walk(target);

      if(cycle) {

        return cycle;
      }
    }

    trail.pop();
    finished.add(file);

    return null;
  };

  for(const file of graph.keys()) {

    const cycle = walk(file);

    if(cycle) {

      return cycle;
    }
  }

  return null;
}

describe("the import graph of the code the browser runs", () => {

  test("the walker names each file of a pair that import each other, and reads a pair joined by type-only imports as no cycle", () => {

    const valuePair = new Map([

      [ "webui/a.ts", "import { b } from \"./b.ts\";\n\nexport const a = b + 1;\n" ],
      [ "webui/b.ts", "import { a } from \"./a.ts\";\n\nexport const b = a + 1;\n" ]
    ]);
    const typePair = new Map([

      [ "webui/a.ts", "import type { B } from \"./b.ts\";\n\nexport type A = B[];\n" ],
      [ "webui/b.ts", "export type { A } from \"./a.ts\";\n\nexport type B = string;\n" ]
    ]);

    assert.deepEqual(findCycle(importGraph(valuePair)), [ "webui/a.ts", "webui/b.ts", "webui/a.ts" ], "the cycle is named file by file");
    assert.equal(findCycle(importGraph(typePair)), null, "type-only imports load nothing, so they close no cycle");
  });

  test("no page module or shared file reaches itself through its value imports", async () => {

    const modules = await readBrowserModules();

    assert.ok(modules.has(path.join("webui", "debug.ts")), "precondition: the walk reads the page modules");
    assert.equal(findCycle(importGraph(modules))?.join(" -> ") ?? null, null, "the browser's modules import one another in a cycle");
  });

  test("the layer reader names an import up a layer, a kit module reaching a tab module and a shared file reaching a kit module among them", () => {

    const modules = new Map([

      [ "routes/a.shared.ts", "import { kit } from \"../webui/kit/kit.ts\";\n\nexport const a = kit;\n" ],
      [ "webui/kit/kit.ts", "import { tab } from \"../tabs/tab.ts\";\nimport { a } from \"../../routes/a.shared.ts\";\n\nexport const kit = tab + a;\n" ],
      [ "webui/landing.ts", "import { status } from \"./status/status.ts\";\n\nexport const pageController = status;\n" ],
      [ "webui/status/status.ts", "import { tab } from \"../tabs/tab.ts\";\n\nexport const status = tab;\n" ],
      [ "webui/tabs/tab.ts", "export const tab = 1;\n" ]
    ]);

    assert.deepEqual(importsUpALayer(importGraph(modules)), [ "routes/a.shared.ts -> webui/kit/kit.ts", "webui/kit/kit.ts -> webui/tabs/tab.ts" ]);
  });

  test("each page module imports its own layer and the layers below it, and each shared file imports only shared files", async () => {

    assert.deepEqual(importsUpALayer(importGraph(await readBrowserModules())), [], "an import reaches up a layer");
  });

  test("the graph the static route reads from each compiled entry's import lines is the graph the TypeScript parser reads from its source", async () => {

    /* The route names a preload link for each module of an entry's graph, which it reads from the compiled modules' import lines, so a graph it read short would
     * leave a module to a later fetch round and one it read long would fetch a module the page never runs. The row compiles every page module and shared file as
     * the build does, with its types erased and its specifiers rewritten to the compiled files, points the route at that tree, and holds each entry's links to the
     * walk of the parser's graph from the entry's source.
     */
    const modules = await readBrowserModules();
    const graph = importGraph(modules);
    const compiled = await mkdtemp(path.join(os.tmpdir(), "prismcast-modules-test-"));
    const toCompiled = (file: string): string => file.split(path.sep).join("/").replace(/\.ts$/, ".js");

    try {

      await Promise.all(Array.from(modules, async ([ file, text ]) => {

        const target = path.join(compiled, toCompiled(file));

        await mkdir(path.dirname(target), { recursive: true });
        await writeFile(target, ts.transpileModule(text, { compilerOptions: COMPILE_OPTIONS, fileName: file }).outputText);
      }));

      setStaticRoot(compiled);

      // Each entry reads the one snapshot the first read loads, so the reads run one after another.
      const graphs = new Map<string, string[]>();

      for(const entry of ENTRIES) {

        // eslint-disable-next-line no-await-in-loop -- the entries read one snapshot, which the first read loads.
        const tags = await entryTags(toCompiled(entry));

        graphs.set(entry, Array.from(tags.matchAll(/<link href="\/static\/[0-9a-f]{16}\/([^"]+)" rel="modulepreload">/g), ([ , file = "" ]) => file));
      }

      for(const [ entry, links ] of graphs) {

        assert.deepEqual(links.toSorted(), Array.from(reachable(graph, entry), toCompiled).toSorted(), entry + "'s links name the parser's graph");
      }

      assert.ok((graphs.get(LANDING_ENTRY)?.length ?? 0) > 2, "precondition: the landing entry reaches modules beyond itself");
      assert.deepEqual(graphs.get(LOAD_GUARD), [toCompiled(LOAD_GUARD)], "the load guard imports nothing, so it runs whichever file of the entry's graph fails");
    } finally {

      setStaticRoot();
      await rm(compiled, { force: true, recursive: true });
    }
  });
});
