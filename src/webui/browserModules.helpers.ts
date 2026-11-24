/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * browserModules.helpers.ts: The one reading of the code the browser runs and its import graph, for the rows that judge it as source: the page modules under
 * src/webui/ and the shared files the server and the page each import.
 */
import { readFile, readdir } from "node:fs/promises";
import path from "node:path";
import ts from "typescript";

// The source root, resolved from this file so the walk does not depend on the directory the runner was started from.
const SOURCE_ROOT = path.join(import.meta.dirname, "..");

// The files only tests run, which the browser never loads.
const TEST_ONLY_SUFFIXES = [ ".fixtures.ts", ".helpers.ts", ".test.ts" ];

/**
 * Reads every page module under src/webui/ and every shared file under src/, the test-only files excluded.
 * @returns Each module's source, by its path relative to the source root.
 */
export async function readBrowserModules(): Promise<Map<string, string>> {

  const entries = await readdir(SOURCE_ROOT, { recursive: true, withFileTypes: true });
  const files = entries.filter((entry) => entry.isFile() && entry.name.endsWith(".ts") && !TEST_ONLY_SUFFIXES.some((suffix) => entry.name.endsWith(suffix)))
    .map((entry) => path.relative(SOURCE_ROOT, path.join(entry.parentPath, entry.name)))
    .filter((file) => file.startsWith("webui" + path.sep) || file.endsWith(".shared.ts"));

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
 * Reads every module a page loads: each module its entries reach through their value imports, the entries included.
 * @param entries - The page's entries, each by its path relative to the source root, such as webui/landing.ts.
 * @returns Each module's text, by its path relative to the source root.
 */
export async function readPageModules(entries: readonly string[]): Promise<Map<string, string>> {

  const modules = await readBrowserModules();
  const graph = importGraph(modules);
  const files = new Set(entries.flatMap((entry) => Array.from(reachable(graph, entry))));

  return new Map(Array.from(modules).filter(([file]) => files.has(file)));
}
