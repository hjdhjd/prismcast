/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * browserModules.helpers.ts: The one reading of the code the browser runs and its import graph, for the rows that judge it as source: the page modules under
 * src/webui/ and the shared files the server and the page each import.
 *
 * The TypeScript projects are the statement of that code and of how it ships, so the reading takes both from them through the compiler's own reader rather than
 * restating either: the page's project, src/webui/tsconfig.json, names the files the browser runs, and the build's project, tsconfig.build.json, the options the
 * build compiles them under.
 */

import path from "node:path";
import { readFile } from "node:fs/promises";
import ts from "typescript";

// The source root, resolved from this file so the walk does not depend on the directory the runner was started from.
const SOURCE_ROOT = path.join(import.meta.dirname, "..");

/**
 * Reads a TypeScript project as the compiler does, its extended projects applied: its options and the files it compiles.
 * @param file - The project's path.
 * @returns The project.
 * @throws An Error naming the project and the compiler's first complaint when the compiler cannot read it, so no row judges a set read empty.
 */
function readProject(file: string): ts.ParsedCommandLine {

  const read = ts.readConfigFile(file, (name) => ts.sys.readFile(name));
  const project = ts.parseJsonConfigFileContent(read.config, ts.sys, path.dirname(file));
  const fault = read.error ?? project.errors[0];

  if(fault) {

    throw new Error("The project " + file + " could not be read: " + ts.flattenDiagnosticMessageText(fault.messageText, " "));
  }

  return project;
}

/**
 * Reads the options the build compiles the browser's code under, for a row that compiles a module on its own as the build does. The options it sets are the ones
 * the package's "type": "module" decides for the build, which a single module's compile cannot read: the build's nodenext takes each file's format from it, so
 * a lone compile would emit CommonJS where the build emits an ES module, and it makes every file a module, so a lone compile would read a file that imports and
 * exports nothing as a script and write the strict-mode directive the build never writes.
 * @returns The build's options, every file compiled as an ES module.
 */
export function readBuildOptions(): ts.CompilerOptions {

  return { ...readProject(path.join(SOURCE_ROOT, "..", "tsconfig.build.json")).options, module: ts.ModuleKind.ESNext, moduleDetection: ts.ModuleDetectionKind.Force };
}

/**
 * Reads every file the page's project compiles: each page module under src/webui/ and each shared file under src/, the test-only files excluded.
 * @returns Each module's source, by its path relative to the source root.
 */
export async function readBrowserModules(): Promise<Map<string, string>> {

  const files = readProject(path.join(SOURCE_ROOT, "webui", "tsconfig.json")).fileNames.map((file) => path.relative(SOURCE_ROOT, file));

  return new Map(await Promise.all(files.map(async (file): Promise<[ string, string ]> => [ file, await readFile(path.join(SOURCE_ROOT, file), "utf8") ])));
}

/**
 * Reads the relative specifiers of a module's value imports and re-exports, the edges that load another module at run time. A type-only import or re-export
 * is erased from the shipped code and loads nothing.
 * @param file - The module's path, for the parser's diagnostics.
 * @param text - The module's source.
 * @returns The specifiers, in source order.
 */
export function valueImports(file: string, text: string): string[] {

  const source = ts.createSourceFile(file, text, ts.ScriptTarget.Latest, false, ts.ScriptKind.TS);

  return source.statements.flatMap((statement) => {

    if(ts.isImportDeclaration(statement) && (statement.importClause?.phaseModifier !== ts.SyntaxKind.TypeKeyword)) {

      return [statement.moduleSpecifier];
    }

    if(ts.isExportDeclaration(statement) && !statement.isTypeOnly && statement.moduleSpecifier) {

      return [statement.moduleSpecifier];
    }

    return [];
  }).filter(ts.isStringLiteral).map((specifier) => specifier.text);
}

/**
 * Builds the import graph of a set of modules: each module's value imports that resolve to another module of the set.
 * @param sources - Each module's source, by its path relative to one root.
 * @returns Each module's imports within the set, by path.
 */
export function importGraph(sources: ReadonlyMap<string, string>): Map<string, string[]> {

  return new Map(Array.from(sources, ([ file, text ]) => [ file, valueImports(file, text).map((specifier) => path.join(path.dirname(file), specifier))
    .filter((target) => sources.has(target)) ]));
}

/**
 * Walks every module an entry reaches through the graph, the entry included.
 * @param graph - Each module's imports, by path.
 * @param entry - The entry.
 * @returns The modules, in the order a depth-first walk meets them.
 */
export function reachable(graph: ReadonlyMap<string, readonly string[]>, entry: string): Set<string> {

  const reached = new Set<string>();
  const walk = (file: string): void => {

    if(reached.has(file)) {

      return;
    }

    reached.add(file);

    for(const target of graph.get(file) ?? []) {

      walk(target);
    }
  };

  walk(entry);

  return reached;
}

/**
 * Reads the source path of a module a page names in its head, as the reading keys it.
 * @param entry - The module's path under the compiled tree, as the static route's PAGE_ENTRIES names it, such as webui/landing.js.
 * @returns The module's source path relative to the source root, such as webui/landing.ts.
 */
export function sourcePathOf(entry: string): string {

  return path.join(...entry.split("/")).replace(/\.js$/, ".ts");
}

/**
 * Reads every module a page loads: each module its entries reach through their value imports, the entries included.
 * @param entries - The page's entries, each by its path under the compiled tree, as the static route's PAGE_ENTRIES names it.
 * @returns Each module's text, by its path relative to the source root.
 */
export async function readPageModules(entries: readonly string[]): Promise<Map<string, string>> {

  const modules = await readBrowserModules();
  const graph = importGraph(modules);
  const files = new Set(entries.flatMap((entry) => Array.from(reachable(graph, sourcePathOf(entry)))));

  return new Map(Array.from(modules).filter(([file]) => files.has(file)));
}
