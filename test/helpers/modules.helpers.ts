/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * modules.helpers.ts: The DOM tier's module loader, which runs the page's TypeScript modules as ES modules inside a happy-dom Window through Node's own module
 * linker.
 */

import { fileURLToPath, pathToFileURL } from "node:url";
import { join, relative, sep } from "node:path";
import type { Window } from "happy-dom";
import { readFileSync } from "node:fs";
import { stripTypeScriptTypes } from "node:module";
import vm from "node:vm";

/* A loader serves one Window and one source root. It reads a module's TypeScript source, strips its types with Node's own stripper, which keeps every position,
 * and builds a vm.SourceTextModule in the Window under the file's URL, so the module's globals are the Window's and a throw's stack names its source file and
 * line. Each import is resolved against its importer's URL and linked to the one instance the Window holds for that file, so a module evaluates once however
 * many modules import it, and each Window holds instances of its own. Each file's stripped source is read once for the process, because every page a suite
 * opens loads the same graph.
 *
 * A row may name stand-ins: a module's path under the root and the source the Window takes in its place, at its own URL, so the stand-in's imports resolve as the
 * module's would and every importer of the module links to the stand-in. A stand-in replaces a module for one loader's Window alone.
 *
 * A graph is built and linked synchronously, through moduleRequests, linkRequests and instantiate, so no import ever meets another's half-linked graph, and the
 * Window takes the graph's new modules only once the whole graph has linked: a graph that fails to build, a missing import among its failures, leaves the Window
 * holding what it held before. Evaluation is the one asynchronous step, and a module already evaluated answers at once.
 *
 * The linker exists only under node --experimental-vm-modules, so this module imports node:vm by its default export and reads the linker at first use: a named
 * import would fail every suite that loads this helper where the flag is absent, the suites that never load a module among them.
 */

/**
 * A module's namespace: its exports by name.
 */
export type ModuleNamespace = Readonly<Record<string, unknown>>;

/**
 * Imports modules into one Window from one source root.
 */
export interface ModuleLoader {

  /**
   * Imports a module and every module beneath it the Window does not hold yet, and evaluates the graph.
   * @param path - The module's path under the source root, such as "webui/debug.ts".
   * @returns The module's namespace.
   * @throws An Error naming the importer and the specifier when an import cannot be read, and whatever a module throws as it evaluates.
   */
  importModule(path: string): Promise<ModuleNamespace>;

  /**
   * Reads the namespace of every module the Window holds.
   * @returns Each module's namespace, by its path under the source root with forward slashes, in the order the Window took them.
   */
  namespaces(): Map<string, ModuleNamespace>;
}

// Each source file's stripped text, by its file URL, read once for the process.
const strippedSources = new Map<string, string>();

/**
 * Reads a source file's text with its types stripped, once for the process.
 * @param url - The file's URL.
 * @returns The stripped text.
 * @throws The read's own error when the file cannot be read.
 */
function strippedSource(url: string): string {

  let source = strippedSources.get(url);

  if(source === undefined) {

    source = stripTypeScriptTypes(readFileSync(fileURLToPath(url), "utf8"));
    strippedSources.set(url, source);
  }

  return source;
}

/**
 * Reads Node's module linker, which the process holds only under --experimental-vm-modules, and whose linkRequests, the synchronous link a graph's build
 * calls, Node holds from 24.8 on.
 * @returns The SourceTextModule class.
 * @throws An Error naming the Node release and the flag when the process runs without the linker or the linker lacks linkRequests.
 */
function readLinker(): typeof vm.SourceTextModule {

  const linker = (vm as Partial<typeof vm>).SourceTextModule;

  if(!linker || ((linker.prototype as Partial<vm.SourceTextModule>).linkRequests === undefined)) {

    throw new Error("The DOM tier runs page modules through Node's module linker, which needs Node 24.8 or later and node --experimental-vm-modules.");
  }

  return linker;
}

/**
 * Creates a module loader for a Window and a source root.
 * @param options - The loader's Window, source root and stand-ins.
 * @param options.root - The directory the paths importModule takes resolve under.
 * @param options.standIns - The source each named module is replaced by, by the module's path under the root with forward slashes. Defaults to none.
 * @param options.window - The Window every module runs in.
 * @returns The loader.
 */
export function createModuleLoader({ root, standIns = {}, window }: { readonly root: string; readonly standIns?: Readonly<Record<string, string>>;
  readonly window: Window; }): ModuleLoader {

  // Every module the Window holds, by its file URL.
  const modules = new Map<string, vm.SourceTextModule>();

  // A file URL's path under the root, with forward slashes, the form the stand-ins and the namespaces name a module by.
  const pathOf = (url: string): string => relative(root, fileURLToPath(url)).split(sep).join("/");

  return {

    async importModule(path: string): Promise<ModuleNamespace> {

      const SourceTextModule = readLinker();

      // The modules this graph builds, by file URL, which the Window takes once the graph has linked.
      const graph = new Map<string, vm.SourceTextModule>();

      /**
       * Builds the module for a file and, depth first, every module beneath it that neither the Window nor this graph holds yet, linking each module's requests
       * to their instances. A file already held, or met again through a cycle, is the instance already built.
       * @param url - The module's file URL.
       * @param importedBy - The importer's URL and the specifier it named, or null for the graph's entry.
       * @returns The module.
       */
      const build = (url: string, importedBy: { readonly importer: string; readonly specifier: string } | null): vm.SourceTextModule => {

        const held = modules.get(url) ?? graph.get(url);

        if(held) {

          return held;
        }

        let source = standIns[pathOf(url)];

        try {

          source ??= strippedSource(url);
        } catch(error) {

          throw new Error(importedBy ? "The module " + importedBy.importer + " imports \"" + importedBy.specifier + "\", which could not be read." :
            "The module " + url + " could not be read.", { cause: error });
        }

        const module = new SourceTextModule(source, { context: window, identifier: url });

        graph.set(url, module);
        module.linkRequests(module.moduleRequests.map(({ specifier }) => build(new URL(specifier, url).href, { importer: url, specifier })));

        return module;
      };

      const module = build(pathToFileURL(join(root, path)).href, null);

      // A graph holding new modules is instantiated from its entry, which resolves every binding across it, before the Window takes them.
      if(graph.size > 0) {

        module.instantiate();

        for(const [ url, built ] of graph) {

          modules.set(url, built);
        }
      }

      await module.evaluate();

      return module.namespace as ModuleNamespace;
    },

    namespaces(): Map<string, ModuleNamespace> {

      return new Map(Array.from(modules, ([ url, module ]) => [ pathOf(url), module.namespace as ModuleNamespace ]));
    }
  };
}
