/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * modules.helpers.test.ts: Tests for the DOM tier's module loader in modules.helpers.ts, on fixture modules the file writes into a temporary directory. A graph
 * spanning folders, with type annotations, a string holding the word import and a top-level await, evaluates each module once; each Window holds an instance
 * of a file of its own; a throw's stack names its source file and line; a missing import rejects naming its importer, and alike on a second import; and a
 * process without the linker's flag, or whose linker lacks linkRequests, is told the Node release and the flag it needs.
 */

import { after, describe, test } from "node:test";
import { fileURLToPath, pathToFileURL } from "node:url";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { Window } from "happy-dom";
import assert from "node:assert/strict";
import { createModuleLoader } from "./modules.helpers.ts";
import { execFile } from "node:child_process";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";

const execFileAsync = promisify(execFile);

// The fixture modules, by their path under the fixture root. Each counts its evaluations on the Window it runs in, so a row reads how often each one ran.
const FIXTURES: Readonly<Record<string, string>> = {

  "shared/values.shared.ts": [
    "export interface Shape {",
    "",
    "  readonly size: number;",
    "}",
    "",
    "await Promise.resolve();",
    "",
    "globalThis.valuesRuns = (globalThis.valuesRuns ?? 0) + 1;",
    "",
    "export const scale: number = 10;",
    "",
    "export const marker: object = {};"
  ].join("\n"),
  "webui/broken.ts": "import { gone } from \"./absent.ts\";\n\nexport const value: unknown = gone;\n",
  "webui/counter.ts": "import { scale } from \"../shared/values.shared.ts\";\n\nexport const counted: number = scale + 1;\n",
  "webui/entry.ts": [
    "import type { Shape } from \"../shared/values.shared.ts\";",
    "import { counted } from \"./counter.ts\";",
    "import { scale } from \"../shared/values.shared.ts\";",
    "",
    "const shape: Shape = { size: 2 };",
    "",
    "globalThis.entryRuns = (globalThis.entryRuns ?? 0) + 1;",
    "",
    "export const text: string = \"import { nothing } from './missing.ts';\";",
    "",
    "export const result: number = (shape.size * scale) + counted;"
  ].join("\n"),
  "webui/thrower.ts": [
    "const reason: string = \"The planted module failed.\";",
    "",
    "export function fail(): never {",
    "",
    "  throw new Error(reason);",
    "}"
  ].join("\n")
};

// The fixture root and the Windows the rows open, removed and closed after the file.
let fixtureRoot = "";
const windows: Window[] = [];

after(async () => {

  await Promise.all(windows.map(async (window) => window.happyDOM.close()));

  if(fixtureRoot.length > 0) {

    await rm(fixtureRoot, { force: true, recursive: true });
  }
});

/**
 * Writes the fixture modules once, into a temporary directory.
 * @returns The fixture root.
 */
async function fixtures(): Promise<string> {

  if(fixtureRoot.length === 0) {

    fixtureRoot = await mkdtemp(path.join(os.tmpdir(), "prismcast-modules-test-"));

    await Promise.all(Object.entries(FIXTURES).map(async ([ file, text ]) => {

      await mkdir(path.dirname(path.join(fixtureRoot, file)), { recursive: true });
      await writeFile(path.join(fixtureRoot, file), text + "\n");
    }));
  }

  return fixtureRoot;
}

/**
 * Opens a Window as the DOM tier builds one, with script evaluation off, which the file closes after its rows.
 * @returns The Window.
 */
function openWindow(): Window {

  const window = new Window({ url: "http://127.0.0.1/" });

  windows.push(window);

  return window;
}

// The sentence a process is told at its first import when it cannot link page modules: the linker's flag absent, or a linker without linkRequests.
const LINKER_REQUIREMENT = "The DOM tier runs page modules through Node's module linker, which needs Node 24.8 or later and node --experimental-vm-modules.";

/**
 * Runs a first import in a child process and reads the message it rejects with.
 * @param options - The child's run.
 * @param options.flags - The Node flags the child runs under.
 * @param options.setup - A statement the child runs before it makes its loader, with node:vm's default export bound to vm.
 * @returns The rejection's message, as the child writes it.
 */
async function firstImportMessage({ flags, setup }: { readonly flags: readonly string[]; readonly setup: string }): Promise<string> {

  // The child runs as a plain process rather than as one of the runner's test processes, and under the flags it is given alone whatever the suite's own
  // environment holds, so the runner's marker for its test processes and the options variable, which can carry the flag, are not passed on.
  const env = { ...process.env };

  delete env["NODE_OPTIONS"];
  delete env["NODE_TEST_CONTEXT"];

  const script = "import vm from \"node:vm\";\n" +
    "import { createModuleLoader } from " + JSON.stringify(new URL("./modules.helpers.ts", import.meta.url).href) + ";\n" +
    setup + "\n" +
    "const loader = createModuleLoader({ root: " + JSON.stringify(fileURLToPath(new URL(".", import.meta.url))) + ", window: {} });\n" +
    "await loader.importModule(\"modules.helpers.ts\").catch((error) => { process.stdout.write(error.message); });\n";
  const { stdout } = await execFileAsync(process.execPath, [ ...flags, "--input-type=module", "--eval", script ], { env });

  return stdout;
}

/**
 * Reads a counter a fixture module keeps on its Window.
 * @param window - The Window.
 * @param name - The counter's name.
 * @returns The count, 0 when the module never ran.
 */
function runs(window: Window, name: string): number {

  return Number((window as unknown as Record<string, unknown>)[name] ?? 0);
}

describe("createModuleLoader", () => {

  test("a graph spanning folders, with annotations, a string holding the word import and a top-level await, evaluates each module once", async () => {

    const window = openWindow();
    const loader = createModuleLoader({ root: await fixtures(), window });
    const entry = await loader.importModule("webui/entry.ts");
    const shared = await loader.importModule("shared/values.shared.ts");

    assert.deepEqual({ result: entry["result"], text: entry["text"] }, { result: 31, text: "import { nothing } from './missing.ts';" },
      "the entry evaluated over its imports, and the string's import named no module");
    assert.deepEqual([ runs(window, "entryRuns"), runs(window, "valuesRuns") ], [ 1, 1 ],
      "the shared file the entry and the counter each import, imported again on its own, evaluated once, and so did the entry");
    assert.equal(shared["scale"], 10, "the shared file imported on its own is the instance the graph linked");
  });

  test("each Window holds an instance of a file of its own", async () => {

    const root = await fixtures();
    const [ first, second ] = [ openWindow(), openWindow() ];
    const [ firstValues, secondValues ] = await Promise.all([ first, second ].map(async (window) => createModuleLoader({ root, window })
      .importModule("shared/values.shared.ts")));

    assert.notEqual(firstValues?.["marker"], secondValues?.["marker"], "each Window evaluated the file into an instance of its own");
    assert.deepEqual([ runs(first, "valuesRuns"), runs(second, "valuesRuns") ], [ 1, 1 ], "each Window ran the file once");
  });

  test("a throw's stack names its source file and line", async () => {

    const root = await fixtures();
    const window = openWindow();
    const thrower = await createModuleLoader({ root, window }).importModule("webui/thrower.ts");
    const fail = thrower["fail"] as () => never;

    assert.throws(fail, (error: unknown) => {

      const stack = (error as Error).stack ?? "";

      assert.ok(error instanceof (window as unknown as { Error: ErrorConstructor }).Error, "the error is the Window's own");
      assert.ok(stack.includes(pathToFileURL(path.join(root, "webui/thrower.ts")).href + ":5:"), "the stack names the file and line 5: " + stack);

      return true;
    });
  });

  test("a missing import rejects naming its importer and the specifier, and rejects alike when imported again, the Window holding none of the failed graph",
    async () => {

      const root = await fixtures();
      const importer = pathToFileURL(path.join(root, "webui/broken.ts")).href;
      const loader = createModuleLoader({ root, window: openWindow() });
      const rejection = { message: "The module " + importer + " imports \"./absent.ts\", which could not be read." };

      await assert.rejects(loader.importModule("webui/broken.ts"), rejection);

      // A Window that kept the importer from the failed graph would answer the second import with that half-built module rather than building the graph again.
      await assert.rejects(loader.importModule("webui/broken.ts"), rejection, "the second import builds the graph again and fails as the first did");
    });

  test("a process without the linker's flag is told it needs --experimental-vm-modules at its first import", async () => {

    assert.equal(await firstImportMessage({ flags: [], setup: "" }), LINKER_REQUIREMENT);
  });

  test("a process whose linker has no linkRequests is told it needs Node 24.8 or later at its first import", async () => {

    // The child runs with the linker's flag and takes linkRequests off the linker, as on a Node release before 24.8, so the linker alone stands in the way.
    const flags = [ "--experimental-vm-modules", "--disable-warning=ExperimentalWarning" ];

    assert.equal(await firstImportMessage({ flags, setup: "delete vm.SourceTextModule.prototype.linkRequests;" }), LINKER_REQUIREMENT);
  });
});
