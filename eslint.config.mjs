/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * eslint.config.mjs: Linting configuration for PrismCast.
 */

import hbPluginUtils, { commonRules, webuiRules } from "homebridge-plugin-utils/eslint";
import { isBuiltin } from "node:module";
import path from "node:path";

/* Project-local ESLint rules. Each rule enforces a convention specific to this codebase that has caused regressions in the past:
 *
 * - clock-port: time is read and timers are armed through the library's Clock port. A direct wall-clock read, a monotonic or uptime read through
 *   process.hrtime or process.uptime where clock.monotonic() carries the reading, a platform timer call, a platform timeout signal, a platform timer handle held
 *   as a type, or an import of node:timers/promises outside a page-context callback is a completeness gap, because it is a moment a test cannot drive and
 *   production cannot redirect. The page-callback exemption is decided by ancestry - a read inside the callback each page method takes as its first argument,
 *   or the one evaluateWithAbort takes as its second, runs in the browser rather than in Node - and the client-script and helper files are exempt by path.
 *
 * - config-write-entry: the configuration is written only through config/settings/configuration.ts, by saveConfiguration for the settings surface and writeProcessFields
 *   for the fields the process owns, so the file and the running configuration move together. Outside src/config/settings/configuration.ts, an import or a
 *   named re-export of the store's writers (mutateConfig, mutateConfigThen) from config/settings/store/configFile.ts, a namespace import or a star re-export
 *   of that module, and an assignment, an update or a delete on a member chain rooted at CONFIG are each a write that goes around those operations. The test,
 *   helper, and client-script files are exempt by path, the same list the clock-port rule reads, because a test seeds a file through the store directly.
 *
 * - capture-entry-only: the capture module under src/capture/ is reached through its entry alone, so a file outside the module imports, re-exports, dynamically
 *   imports or names in an import type nothing under src/capture/ but src/capture/index.ts. The import source is resolved against the linted file's directory,
 *   so every relative spelling of an internal path is caught, and a dynamic import whose source is not a string literal is not read.
 *
 * - capture-imports-inward: the capture module's production files import nothing of PrismCast's, so the module can stand on its own with changes to its
 *   imports alone. A file under src/capture/ reads only a relative path that resolves under src/capture/, a Node builtin with or without its node: prefix, or
 *   a package whose root is homebridge-plugin-utils, puppeteer-core or ws, type-only imports held the same; a file under src/capture/extension/ runs in Chrome
 *   and reads only relative paths under src/capture/. A test file under src/capture/, one whose name ends .test.ts, may also read the testing barrel,
 *   src/testing.helpers.ts, because an extraction of the module carries the test helpers its suites use, and the barrel alone, because the
 *   testingSubmoduleImports ban holds every suite outside src/testing/ to it. The rule reads import declarations, re-exports with a source, dynamic imports and
 *   import types, and refuses a dynamic import whose source is not a string literal, because a source it cannot read is one it cannot prove inward.
 *
 * - header-blank-line: the block comment that opens a file, its copyright header, stands over one empty line, because TypeScript's emit drops a comment
 *   attached to a statement it erases, a type-only import above all, and a comment with an empty line under it belongs to the file and is emitted whatever
 *   follows. The rule reads only a text whose first character opens a block comment and passes one holding nothing after that comment. Its fix inserts the
 *   line breaks that leave one empty line under the comment. The rule reads lines by the tokens on them, so a second empty line is the stock no-multiple-empty-lines
 *   rule's to refuse, and whitespace on the comment's closing line or the line under it the stock no-trailing-spaces rule's.
 *
 * - log-format-arguments: a non-debug log line is one sentence with its values in its prose, so every argument an info, warn or error call hands the project
 *   logger after its message is consumed by a format specifier in that message, and the count of those specifiers equals the count of those arguments. An
 *   argument no specifier consumes renders outside the sentence, and a specifier with no argument renders as itself. The rule is syntactic, because the
 *   convention lives in the call's own text, which a type adds nothing to: it reads a message that is a string literal or a + concatenation of literals and
 *   leaves a message of any other shape alone, whose specifiers no reading of the call can count. It reads LOG and the names a logger is held under (streamLog,
 *   log and logger), and never a debug call, because debug lines are fragments by convention.
 *
 * - no-window-open: a page opens through openSharedWindowTab, which creates its tab through the capture extension and so gives it no opener. A page that
 *   window.open creates holds a reference to its opener that lets each script the other, so Chrome runs a page and its same-site opener in one renderer, and a
 *   hang or a crash in one reaches the other. The rule refuses window.open, globalThis.open and self.open, called or read, dotted or bracketed, each object read
 *   by its name; an open property destructured from any of them; and a bare open that no declaration in the source binds, which is the global one. It reads the
 *   parsed source alone, so a string of code a page evaluates is not read.
 *
 * - webui-imports: the page modules under src/webui/ run in the browser alone, a *.shared.ts file runs in Node and in the browser alike, and every other file
 *   runs in Node, so each file's imports hold it to where it runs. A file under src/webui/ imports only a relative path that resolves under src/webui/ or to a
 *   file named *.shared.ts, a *.shared.ts file imports only *.shared.ts files, and any other file imports nothing that resolves under src/webui/. Type-only
 *   imports are held as value imports are, because a type import still pulls its file into the page's compile. The rule reads import declarations, re-exports
 *   with a source, dynamic imports and import types, and in a page module or a shared file refuses a source that is not a string literal, because a source it
 *   cannot read is one it cannot place.
 *
 * Every project-local rule is exported (named) so unit tests under src/ can import it and exercise the rule logic via ESLint's RuleTester, and each stock
 * entry this file defines for a path convention is exported beside them, so its suite lints with the entry the config deploys. The default export of this
 * file is the full flat config; the named `rules` export is just the rule definitions, decoupled from homebridge-plugin-utils for testability.
 */
// A path with forward slashes, the form every rule compares paths in whatever the platform's separator.
const slashed = (file) => file.split(path.sep).join("/");

// Reads the directory a path sits under for one folder of src, as the path through its first src/<folder> segment, or null for a path outside the folder. Each
// boundary rule reads a file's place and an import's target through this one reading.
const srcFolderRoot = (folder) => {

  const pattern = new RegExp("^(.*?/src/" + folder + ")(?:/|$)");

  return (file) => pattern.exec(slashed(file))?.[1] ?? null;
};

// The capture module's directory and the page modules' directory a path sits under.
const captureRootOf = srcFolderRoot("capture");
const webuiRootOf = srcFolderRoot("webui");

// A relative import source resolved against the linted file's directory, so every relative spelling of a path reads as the one path.
const resolvedSource = (filename, source) => slashed(path.resolve(path.dirname(filename), source));

// The listeners an import source travels through, each handing its node and the node holding the source to one callback: an import declaration, a re-export
// that names a source, a dynamic import, and an import type in a type position.
const importSourceListeners = (onSource) => ({

  ExportAllDeclaration: (node) => { onSource(node, node.source); },
  ExportNamedDeclaration: (node) => {

    if(node.source) {

      onSource(node, node.source);
    }
  },
  ImportDeclaration: (node) => { onSource(node, node.source); },
  ImportExpression: (node) => { onSource(node, node.source); },
  TSImportType: (node) => { onSource(node, node.source); }
});

// A source the boundary rules can read: a string literal, which is every static import's form and the form a dynamic import takes when its target is fixed.
const literalSource = (source) => ((source?.type === "Literal") && (typeof source.value === "string")) ? source.value : null;

// The references to the given names that no declaration in the linted source binds: each one the scope manager leaves unresolved, and each one resolving to a
// global-scope variable with no definition in the source, which is the form a library global takes. A reference resolving to a declaration of the same name
// is a shadow and is never returned. Each rule refusing a platform global reads its references through this one walk.
const undeclaredGlobalReferences = (globalScope, names) => [
  ...globalScope.variables.filter((variable) => names.has(variable.name) && (variable.defs.length === 0)).flatMap((variable) => variable.references),
  ...globalScope.through.filter((reference) => names.has(reference.identifier.name))
];

export const rules = {

  "capture-entry-only": {

    create(context) {

      // The module's own files reach each other freely, so the rule reads only the files outside it.
      if(captureRootOf(context.filename) !== null) {

        return {};
      }

      return importSourceListeners((node, sourceNode) => {

        const source = literalSource(sourceNode);

        if((source === null) || !source.startsWith(".")) {

          return;
        }

        // The source is resolved against the linted file's directory, so every relative spelling of a path under the module is caught, a bare directory among them.
        const resolved = resolvedSource(context.filename, source);
        const root = captureRootOf(resolved);

        if((root !== null) && (resolved !== (root + "/index.ts"))) {

          context.report({ data: { source }, messageId: "internalImport", node });
        }
      });
    },
    meta: {

      docs: {

        description: "The capture module is reached through src/capture/index.ts alone, so nothing outside it imports any other file under src/capture/."
      },
      messages: {

        internalImport: "Reach the capture module through src/capture/index.ts, its entry, never through '{{source}}'."
      },
      schema: [],
      type: "problem"
    }
  },
  "capture-imports-inward": {

    create(context) {

      const filename = slashed(context.filename);
      const root = captureRootOf(filename);

      if(root === null) {

        return {};
      }

      // The extension's sources run in Chrome, where a package or a Node builtin does not exist, so they read only the module's own files.
      const inExtension = filename.startsWith(root + "/extension/");
      const packages = new Set([ "homebridge-plugin-utils", "puppeteer-core", "ws" ]);

      // A test file may also read the testing barrel beside the module, because an extraction of the module carries the test helpers its suites use. The barrel is
      // the one path admitted, since the testingSubmoduleImports ban holds every suite outside src/testing/ to it.
      const testingBarrel = filename.endsWith(".test.ts") ? (path.dirname(root) + "/testing.helpers.ts") : null;

      // A package's root: the scope and name of a scoped package, and the first segment of any other, so a subpath export of an admitted package is admitted too.
      const packageRoot = (source) => source.split("/").slice(0, source.startsWith("@") ? 2 : 1).join("/");

      const admitted = (source) => {

        if(source.startsWith(".")) {

          const resolved = resolvedSource(context.filename, source);

          return (resolved === root) || resolved.startsWith(root + "/") || (resolved === testingBarrel);
        }

        return !inExtension && (isBuiltin(source) || packages.has(packageRoot(source)));
      };

      return importSourceListeners((node, sourceNode) => {

        const source = literalSource(sourceNode);

        if(source === null) {

          context.report({ messageId: "computedSource", node });

          return;
        }

        if(!admitted(source)) {

          context.report({ data: { source }, messageId: inExtension ? "extensionImport" : "outsideImport", node });
        }
      });
    },
    meta: {

      docs: {

        description: "The capture module imports only its own files, Node builtins, homebridge-plugin-utils, puppeteer-core and ws, its test files the testing " +
          "barrel besides, and its extension sources only its own files, so the module stands on its own with changes to its imports alone."
      },
      messages: {

        computedSource: "A file under src/capture/ imports only from a source written as a string literal, which is the one form this boundary can read.",
        extensionImport: "A file under src/capture/extension/ runs in Chrome and imports only a relative path under src/capture/, never '{{source}}'.",
        outsideImport: "A file under src/capture/ imports only from src/capture/, a Node builtin, homebridge-plugin-utils, puppeteer-core or ws, never '{{source}}'."
      },
      schema: [],
      type: "problem"
    }
  },
  "clock-port": {

    create(context) {

      // The callback forms that hand a function to the page: a member call whose property is one of these takes the page function as its first argument, and the
      // project's own evaluateWithAbort takes it as its second. A read inside such a callback runs in the browser, never in Node, so it is never a port consumer.
      const pageMethods = new Set([ "evaluate", "evaluateHandle", "evaluateOnNewDocument" ]);
      const timerGlobals = new Set([ "clearInterval", "clearTimeout", "setInterval", "setTimeout" ]);

      // The process members whose readings clock.monotonic() carries, each mapped to the message that names the port's form for it.
      const processClockReads = new Map([ [ "hrtime", "processHrtime" ], [ "uptime", "processUptime" ] ]);

      const isPageCallback = (fn) => {

        const call = fn.parent;

        if(!call || (call.type !== "CallExpression")) {

          return false;
        }

        const index = call.arguments.indexOf(fn);
        const callee = call.callee;

        if((callee.type === "MemberExpression") && !callee.computed && (callee.property.type === "Identifier") && pageMethods.has(callee.property.name)) {

          return index === 0;
        }

        return (callee.type === "Identifier") && (callee.name === "evaluateWithAbort") && (index === 1);
      };

      // Walks upward from a node to the file's root. The walk continues past every function boundary, because a helper defined inside a page callback is still
      // page code, and stops only at the first function that is itself a page callback argument.
      const insidePageCallback = (node) => {

        for(let current = node.parent; current; current = current.parent) {

          if(((current.type === "ArrowFunctionExpression") || (current.type === "FunctionExpression")) && isPageCallback(current)) {

            return true;
          }
        }

        return false;
      };

      const report = (node, messageId, data = {}) => {

        if(!insidePageCallback(node)) {

          context.report({ data, messageId, node });
        }
      };

      const isMemberCall = (node, objectName, propertyName) => (node.callee.type === "MemberExpression") && !node.callee.computed &&
        (node.callee.object.type === "Identifier") && (node.callee.object.name === objectName) && (node.callee.property.type === "Identifier") &&
        (node.callee.property.name === propertyName);

      return {

        CallExpression(node) {

          // AbortSignal.any is deliberately absent: it composes signals somebody else armed and reads no time of its own, so it is not a port consumer.
          if(isMemberCall(node, "AbortSignal", "timeout")) {

            report(node, "abortTimeout");
          }

          if(isMemberCall(node, "Date", "now")) {

            report(node, "dateNow");
          }

          if(isMemberCall(node, "performance", "now")) {

            report(node, "performanceNow");
          }
        },

        ImportDeclaration(node) {

          if((node.source.value === "node:timers/promises") || (node.source.value === "timers/promises")) {

            context.report({ messageId: "timersImport", node });
          }
        },

        // The member itself is matched rather than a call of it, so process.hrtime(), process.hrtime.bigint() and a bare reference handed elsewhere each read the
        // platform clock once and each report once. A computed member is not read.
        MemberExpression(node) {

          if(!node.computed && (node.object.type === "Identifier") && (node.object.name === "process") && (node.property.type === "Identifier") &&
            processClockReads.has(node.property.name)) {

            report(node, processClockReads.get(node.property.name));
          }
        },

        NewExpression(node) {

          if((node.callee.type === "Identifier") && (node.callee.name === "Date") && (node.arguments.length === 0)) {

            report(node, "newDate");
          }
        },

        // The global timer functions are matched by scope resolution rather than by name, so a registry's or a clock's own setTimeout member never matches: only an
        // identifier that resolves to the global binding, or to nothing at all, is the platform timer. A locally declared binding of the same name is a shadow and
        // stays out of the report. A reference from a type query (ReturnType<typeof setTimeout>) is the platform handle held as a type, and gets its own message.
        "Program:exit"(node) {

          const globalScope = context.sourceCode.getScope(node);
          const flag = (reference) => {

            const identifier = reference.identifier;
            const parent = identifier.parent;

            if((parent?.type === "MemberExpression") && (parent.property === identifier)) {

              return;
            }

            report(identifier, (parent?.type === "TSTypeQuery") ? "timerHandleType" : "globalTimer", { name: identifier.name });
          };

          for(const reference of undeclaredGlobalReferences(globalScope, timerGlobals)) {

            flag(reference);
          }
        }
      };
    },
    meta: {

      docs: {

        description: "Time is read and timers are armed through the library's Clock port. Direct wall-clock reads, monotonic and uptime reads that " +
          "clock.monotonic() carries, and platform timer calls outside a page-context callback are a completeness gap."
      },
      messages: {

        abortTimeout: "Bound a wait through the Clock port (timeoutSignal in utils/waits/delay.ts, which carries the caller's own reason), never AbortSignal.timeout().",
        dateNow: "Read the instant through the Clock port (clock.now() or a now parameter), never Date.now(). A read inside a page.evaluate callback is exempt " +
          "by its ancestry.",
        globalTimer: "Arm and clear timers through the Clock port (clock.schedule, clock.delay, or a TimerRegistry), never the platform's {{name}}.",
        newDate: "Build a Date from an instant the Clock port supplied (new Date(clock.now())), never from the argument-less constructor.",
        performanceNow: "Measure elapsed time through the Clock port (clock.monotonic() or startTimer(clock)), never performance.now().",
        processHrtime: "Read the monotonic clock through the Clock port (clock.monotonic()), never process.hrtime.",
        processUptime: "Read the process uptime through getProcessUptime() in utils/timing.ts, which counts on clock.monotonic(), never process.uptime().",
        timerHandleType: "Hold an armed timer as the Clock port's Disposable handle or under a TimerRegistry key, never as the platform's {{name}} handle type.",
        timersImport: "Sleep through the Clock port (clock.delay or the delay policy in utils/waits/delay.ts), never node:timers/promises."
      },
      schema: [],
      type: "problem"
    }
  },
  "config-write-entry": {

    create(context) {

      // The configuration layer is the one module that writes the configuration, so it is the one file the rule leaves alone.
      if(slashed(context.filename).endsWith("src/config/settings/configuration.ts")) {

        return {};
      }

      const writers = new Set([ "mutateConfig", "mutateConfigThen" ]);

      // A source names the store module when it resolves, against the linted file's own directory, to src/config/settings/store/configFile.ts. Resolving the path
      // rather than matching its text catches every relative spelling of the module, and leaves alone a file of the same name in another directory.
      const namesStoreModule = (source) => (typeof source === "string") && source.startsWith(".") &&
        resolvedSource(context.filename, source).endsWith("src/config/settings/store/configFile.ts");

      // A module export name is an identifier, or a string literal in the arbitrary-name form.
      const exportName = (node) => (node.type === "Identifier") ? node.name : node.value;

      // A write target is rooted at CONFIG when walking its member chain down through every object ends at that identifier. The walk reaches a write at any
      // depth and through a computed member, so CONFIG.a, CONFIG.a.b.c and CONFIG["a"].b are each caught.
      const isConfigChain = (node) => {

        if(node.type !== "MemberExpression") {

          return false;
        }

        let root = node;

        while(root.type === "MemberExpression") {

          root = root.object;
        }

        return (root.type === "Identifier") && (root.name === "CONFIG");
      };

      return {

        AssignmentExpression(node) {

          if(isConfigChain(node.left)) {

            context.report({ messageId: "configWrite", node });
          }
        },

        ExportAllDeclaration(node) {

          if(namesStoreModule(node.source.value)) {

            context.report({ messageId: "starExport", node });
          }
        },

        ExportNamedDeclaration(node) {

          if(!node.source || !namesStoreModule(node.source.value)) {

            return;
          }

          for(const specifier of node.specifiers) {

            if(writers.has(exportName(specifier.local))) {

              context.report({ data: { name: exportName(specifier.local) }, messageId: "writerReExport", node: specifier });
            }
          }
        },

        ImportDeclaration(node) {

          if(!namesStoreModule(node.source.value)) {

            return;
          }

          for(const specifier of node.specifiers) {

            if(specifier.type === "ImportNamespaceSpecifier") {

              context.report({ messageId: "namespaceImport", node: specifier });

              continue;
            }

            if((specifier.type === "ImportSpecifier") && writers.has(exportName(specifier.imported))) {

              context.report({ data: { name: exportName(specifier.imported) }, messageId: "writerImport", node: specifier });
            }
          }
        },

        UnaryExpression(node) {

          if((node.operator === "delete") && isConfigChain(node.argument)) {

            context.report({ messageId: "configWrite", node });
          }
        },

        UpdateExpression(node) {

          if(isConfigChain(node.argument)) {

            context.report({ messageId: "configWrite", node });
          }
        }
      };
    },
    meta: {

      docs: {

        description: "The configuration is written only through config/settings/configuration.ts's saveConfiguration and writeProcessFields. A store writer " +
          "imported from config/settings/store/configFile.ts, or a write to CONFIG, anywhere else bypasses them."
      },
      messages: {

        configWrite: "Change the running configuration through config/settings/configuration.ts's saveConfiguration or writeProcessFields, never by writing to " +
          "CONFIG directly.",
        namespaceImport: "Import config/settings/store/configFile.ts by name, never as a namespace, so its store writers stay out of reach outside " +
          "config/settings/configuration.ts.",
        starExport: "Never re-export config/settings/store/configFile.ts wholesale, because that carries its store writers past config/settings/configuration.ts.",
        writerImport: "Write the configuration through config/settings/configuration.ts's saveConfiguration or writeProcessFields, never through {{name}} " +
          "imported from config/settings/store/configFile.ts.",
        writerReExport: "Never re-export {{name}} from config/settings/store/configFile.ts, because the configuration is written only through " +
          "config/settings/configuration.ts."
      },
      schema: [],
      type: "problem"
    }
  },
  "header-blank-line": {

    create(context) {

      const sourceCode = context.sourceCode;

      return {

        Program() {

          const [header] = sourceCode.getAllComments();

          // Only a block comment at the text's first character is a header, so a text opening with a line comment, a statement or a line break is not read.
          if((header?.type !== "Block") || (header.range[0] !== 0)) {

            return;
          }

          // The header passes when nothing follows it, or when the first token or comment after it starts two lines or more below its closing line, so nothing but
          // whitespace follows the comment on that line or stands on the line under it.
          const next = sourceCode.getTokenAfter(header, { includeComments: true });

          if((next === null) || (next.loc.start.line > (header.loc.end.line + 1))) {

            return;
          }

          // A token sharing the comment's closing line takes two line breaks to stand one empty line below it, and a token on the next line takes one.
          context.report({

            fix: (fixer) => fixer.insertTextAfter(header, (next.loc.start.line === header.loc.end.line) ? "\n\n" : "\n"),
            loc: header.loc,
            messageId: "blankLine"
          });
        }
      };
    },
    meta: {

      docs: {

        description: "The block comment that opens a file stands over one empty line, so TypeScript's emit reads it as the file's own comment and keeps it when " +
          "the statement under it is erased."
      },
      fixable: "whitespace",
      messages: {

        blankLine: "The block comment that opens a file stands over one empty line, which keeps it in the compiled file whatever statement follows it."
      },
      schema: [],
      type: "layout"
    }
  },
  "log-format-arguments": {

    create(context) {

      const levels = new Set([ "error", "info", "warn" ]);
      const receivers = new Set([ "LOG", "log", "logger", "streamLog" ]);

      // The text of a message built from string literals alone, joined across its + concatenations, or null for a message of any other shape, whose specifiers
      // cannot be read from the call.
      const literalText = (node) => {

        if((node.type === "Literal") && (typeof node.value === "string")) {

          return node.value;
        }

        if((node.type !== "BinaryExpression") || (node.operator !== "+")) {

          return null;
        }

        const left = literalText(node.left);
        const right = literalText(node.right);

        return ((left === null) || (right === null)) ? null : left + right;
      };

      return {

        CallExpression(node) {

          const callee = node.callee;

          if((callee.type !== "MemberExpression") || callee.computed || (callee.object.type !== "Identifier") || !receivers.has(callee.object.name) ||
            (callee.property.type !== "Identifier") || !levels.has(callee.property.name) || (node.arguments.length === 0)) {

            return;
          }

          const message = literalText(node.arguments[0]);

          if(message === null) {

            return;
          }

          // An escaped percent renders as one literal percent sign and consumes no argument, so every escape is removed before the specifiers are counted, and
          // "%%s" reads as a percent sign and an "s".
          const specifiers = message.replaceAll("%%", "").match(/%[sdifjoOc]/g)?.length ?? 0;

          if(specifiers !== (node.arguments.length - 1)) {

            context.report({ messageId: "specifierCount", node });
          }
        }
      };
    },
    meta: {

      docs: {

        description: "A non-debug log line is one sentence with its values in its prose, so every argument after the message is consumed by a format specifier."
      },
      messages: {

        specifierCount: "A non-debug log call's arguments are each consumed by a specifier in its message; values belong in the sentence."
      },
      schema: [],
      type: "problem"
    }
  },
  "no-window-open": {

    create(context) {

      const globalObjects = new Set([ "globalThis", "self", "window" ]);
      const openNames = new Set(["open"]);

      // A global object is read by its name alone, so a local declared under one of those names is refused with it.
      const isGlobalObject = (node) => (node?.type === "Identifier") && globalObjects.has(node.name);

      // A key names open when it is the string "open", bracketed or quoted, or the identifier open written without brackets. A bracketed identifier is a variable
      // whose value the rule cannot read.
      const namesOpen = (key, computed) => (key.type === "Literal") ? (key.value === "open") : (!computed && (key.type === "Identifier") && (key.name === "open"));

      // An object pattern destructured from a global object reports each property it takes by the name open, in a declaration and an assignment alike.
      const reportPattern = (pattern, source) => {

        if((pattern.type !== "ObjectPattern") || !isGlobalObject(source)) {

          return;
        }

        for(const property of pattern.properties) {

          if((property.type === "Property") && namesOpen(property.key, property.computed)) {

            context.report({ messageId: "windowOpen", node: property });
          }
        }
      };

      return {

        AssignmentExpression(node) {

          reportPattern(node.left, node.right);
        },

        // The member itself is matched rather than a call of it, so a call and a read handed elsewhere each report once.
        MemberExpression(node) {

          if(isGlobalObject(node.object) && namesOpen(node.property, node.computed)) {

            context.report({ messageId: "windowOpen", node });
          }
        },

        // A bare open that no declaration binds is the window's own, which a page callback reaches without naming the window. An open the source imports or
        // declares is a shadow and stays out of the report.
        "Program:exit"(node) {

          for(const reference of undeclaredGlobalReferences(context.sourceCode.getScope(node), openNames)) {

            context.report({ messageId: "windowOpen", node: reference.identifier });
          }
        },

        VariableDeclarator(node) {

          reportPattern(node.id, node.init);
        }
      };
    },
    meta: {

      docs: {

        description: "PrismCast opens every page with no opener, so no code names window.open, globalThis.open or self.open: a page with an opener " +
          "shares its renderer with its same-site opener, and a hang or a crash in one reaches the other."
      },
      messages: {

        windowOpen: "A page opens with no opener, through openSharedWindowTab or the capture extension's chrome.tabs.create: a page window.open creates shares " +
          "its opener's renderer, so a hang or crash in one reaches the other."
      },
      schema: [],
      type: "problem"
    }
  },
  "webui-imports": {

    create(context) {

      const filename = slashed(context.filename);

      // A shared file runs in Node and in the browser alike, so it is held as a shared file wherever it sits, under src/webui/ among the rest.
      const isShared = filename.endsWith(".shared.ts");
      const isPage = !isShared && (webuiRootOf(filename) !== null);

      return importSourceListeners((node, sourceNode) => {

        const source = literalSource(sourceNode);

        if(source === null) {

          if(isShared || isPage) {

            context.report({ messageId: "computedSource", node });
          }

          return;
        }

        // Only a relative source names a file of PrismCast's, so a package or a Node builtin resolves to no path and is never a page module or a shared file.
        const resolved = source.startsWith(".") ? resolvedSource(context.filename, source) : null;
        const toShared = (resolved !== null) && resolved.endsWith(".shared.ts");
        const toPage = (resolved !== null) && (webuiRootOf(resolved) !== null);

        if(isShared && !toShared) {

          context.report({ data: { source }, messageId: "sharedImport", node });
        } else if(isPage && !toPage && !toShared) {

          context.report({ data: { source }, messageId: "pageImport", node });
        } else if(!isShared && !isPage && toPage) {

          context.report({ data: { source }, messageId: "serverImport", node });
        }
      });
    },
    meta: {

      docs: {

        description: "A page module imports only page modules and shared files, a shared file imports only shared files, and no other file imports a page " +
          "module, so the browser runs only browser code and Node never loads code written for the browser."
      },
      messages: {

        computedSource: "A page module or a shared file imports only from a source written as a string literal, which is the one form this boundary can read.",
        pageImport: "A file under src/webui/ runs in the browser and imports only a relative path under src/webui/ or a *.shared.ts file, never '{{source}}'.",
        serverImport: "Only the browser runs the files under src/webui/, so a file outside them never imports '{{source}}'.",
        sharedImport: "A *.shared.ts file runs in Node and in the browser alike and imports only other *.shared.ts files, never '{{source}}'."
      },
      schema: [],
      type: "problem"
    }
  }
};

const prismcastPlugin = { rules };

// The files only tests run: the test suites and their helpers and the testing infrastructure.
const testOnlyIgnores = [ "src/**/*.helpers.ts", "src/**/*.test.ts", "src/testing/**/*.ts", "src/testing.helpers.ts" ];

// The browser-shipped TypeScript: the page modules under src/webui/, which the browser alone runs, and the shared files, which the server and the page each
// import. The preset holds each browser-safe, and the webui-imports rule holds their imports.
const browserShipped = [ "src/webui/**/*.ts", "src/**/*.shared.ts" ];

// The files whose code the user's own browser runs: the page modules. A page that code opens is never one of PrismCast's streams. A shared file is not among
// them, because it runs in Node too, so the Node-runtime rules hold it as they hold the server's code.
const browserRunIgnores = ["src/webui/**/*.ts"];

// The files the Node-runtime rules skip: the test-only files, the files the user's own browser runs, and the capture extension's sources, which Chrome runs.
// The clock-port, config-write-entry and log-format-arguments blocks read this one list.
const nodeRuntimeIgnores = [ ...testOnlyIgnores, ...browserRunIgnores, "src/capture/extension/**" ];

// A cast or a type predicate to Markup outside the markup helper, the one module that makes a Markup by declaration, reported as an error in a file the browser
// runs and in an index file, and at the preset's warning in every other server file, so every other module builds markup through the helper's joins and
// escapes. The selectors read a cast whose written type is Markup by that name, written with as or in angle brackets, and a type predicate naming it; a cast
// to a type that holds Markup inside another, such as Markup[] or a record of Markup, and a cast through another name for the type are not read.
const markupCasts = [{

  message: "Build Markup through html(), joinMarkup() or escapeHtml(), because src/utils/rules/markup.shared.ts is the one module that declares a value to be " +
    "Markup.",
  selector: ":matches(TSAsExpression, TSTypeAssertion)[typeAnnotation.typeName.name=Markup], TSTypePredicate[typeAnnotation.typeAnnotation.typeName.name=Markup]"
}];

// A write of markup into the page outside the page's sink module in the forms these selectors name, refused so a placement in them goes through placeMarkup()
// or insertMarkup(), whose markup parameter takes Markup: an assignment, = or +=, to a member named innerHTML or outerHTML, dotted or a bracketed literal, and a
// call of a member named insertAdjacentHTML or setHTMLUnsafe. A read of innerHTML or outerHTML stays open, as does a write in a form the selectors do not name.
const markupSinks = [{

  message: "Place markup through placeMarkup() or insertMarkup() of src/webui/kit/dom.ts, whose markup parameters take Markup.",
  selector: "AssignmentExpression[operator=/^[+]?=$/]:matches([left.computed=false][left.property.name=/^(inner|outer)HTML$/], " +
    "[left.computed=true][left.property.value=/^(inner|outer)HTML$/]), CallExpression[callee.property.name=/^(insertAdjacentHTML|setHTMLUnsafe)$/]"
}];

// A top-level statement of an index.ts that is not an export from a source, reported so an index lists its folder's exports and no code sits in one. The
// selector passes a re-export in any form, named or star, type-only or not, and reports an import, a declaration, an export with no source and any other
// statement, each once.
export const indexStatements = [{

  message: "An index.ts holds re-exports alone, each an export from a source, so this statement belongs in a module of the folder the index re-exports.",
  selector: "Program > :not(ExportAllDeclaration, ExportNamedDeclaration[source])"
}];

// A test helper or its test under src/types/, reported once as the whole file, because src/types/ holds type definitions alone and a helper belongs beside the
// production module that constructs the value it builds, as src/streaming/registry.helpers.ts sits beside src/streaming/registry.ts.
export const helpersInTypes = [{

  message: "Test helpers (*.helpers.ts) and their tests must not live under src/types/. Move this file adjacent to the production module that constructs the " +
    "value (e.g., a ResolvedChannel factory belongs in src/config/channels/userChannels.helpers.ts, not src/types/channels.helpers.ts).",
  selector: "Program"
}];

// An import or a re-export of a testing submodule, a source ending testing/<name>.helpers.ts or testing/<name>.helpers.test.ts whatever path leads to it,
// refused so a file outside src/testing/ reaches the testing helpers through the barrel, src/testing.helpers.ts, and the submodules can change without
// rippling through the suites. The barrel's own source has no slash after testing and does not match, and the match is case-sensitive, so it reads a
// submodule's name as the tree spells it.
export const testingSubmoduleImports = [{

  caseSensitive: true,
  message: "Import testing helpers from '../testing.helpers.ts' (the barrel). The src/testing/ submodules are implementation details of the barrel; holding all " +
    "callers to the barrel keeps a single canonical entry point and lets the implementation evolve without rippling through the suite.",
  regex: "(?:^|/)testing/[^/]+\\.helpers(\\.test)?\\.ts$"
}];

export default hbPluginUtils({

  allowDefaultProject: ["eslint.config.mjs"],

  /* Project-level ESLint overrides applied after the homebridge-plugin-utils base. The block scoped to the TypeScript sources under src and test defers
   * dot-notation to the TS-aware rule so it stops fighting the tsconfig's noPropertyAccessFromIndexSignature - bracket access on index-signature
   * properties is required by tsc and must be allowed by ESLint. The block scoped to the test files relaxes these rules: describe and test from node:test
   * return Promise<void> by design (no-floating-promises would fire on every test invocation), and tests own their preconditions and use `value!` when
   * reading out fixture-shaped data (no-non-null-assertion). The block scoped to the src and test TypeScript sources, excluding the testing helpers' own
   * implementation directory and the barrel, refuses an import or a re-export of a testing submodule through no-restricted-imports, so every other file reaches the
   * testing helpers through the barrel; those are left out because the barrel re-exports the submodules and its implementation imports from them. The block scoped to
   * the src and test TypeScript sources enforces the capture module's boundary rules, so the module imports nothing of PrismCast's and PrismCast reaches it
   * through its entry alone; each rule reads its own scope from the linted file's path, so one block serves them all. The block scoped to this file and the src and test
   * TypeScript sources enforces the header-blank-line rule, so every file lint reads holds one empty line under the comment that opens it and the compiler's emit keeps
   * that comment. The block scoped to the src TypeScript sources less the Node-runtime ignore list enforces the clock-port rule, so every time read and timer in server
   * code goes through the Clock port. The block with the same scope and the same ignore list enforces the config-write-entry rule, so every configuration write in server
   * code goes through config/settings/configuration.ts. The block with the same scope and the same ignore list enforces the log-format-arguments rule, so every non-debug
   * log line in server code carries its values in its sentence. The block with the same scope less the test-only and browser-run lists enforces the no-window-open rule,
   * so no code that runs in Node or in PrismCast's Chrome opens a page through window.open, which would give the page an opener. The block scoped to the browser-shipped
   * files less the test-only list turns off the preset's own-folder import rule, which refuses every .. segment and so every shared file beside its owner, in favor of
   * the webui-imports rule, and the block scoped to the src TypeScript sources less the test-only list enforces that rule, so a page module reaches only page modules and
   * shared files, a shared file only shared files, and no other file a page module. The block scoped to the src TypeScript sources less the test-only list and the
   * browser-shipped files, and the block scoped to the browser-shipped files less the test-only list, the markup helper and the page's sink module, each report a cast or
   * a type predicate to Markup through no-restricted-syntax, the first at the preset's warning and the second as an error, so only the markup helper declares a value to
   * be Markup, and the second also refuses a write of markup into the page in the forms its sink selectors name, an assignment to a member named innerHTML or outerHTML
   * and a call of a member named insertAdjacentHTML or setHTMLUnsafe, so a placement in those forms goes through the page's sink module, src/webui/kit/dom.ts. The block
   * scoped to the markup helper alone refuses the write and exempts the helper from the cast ban, and the block scoped to the page's sink module alone refuses the cast
   * and exempts the module from the sink check, so each browser-shipped file outside the test-only list reads exactly one of these blocks. The block scoped to every
   * index.ts under src less the process entry, src/index.ts, reports through no-restricted-syntax each top-level statement but an export from a source, so an index lists
   * its folder's exports and no code sits in one; a files glob reads a path from this file's directory, so the entry is told apart wherever the repository is checked
   * out. It stands after every other block that sets no-restricted-syntax for an index file, so no later block replaces its setting and an index the browser runs is held
   * as well, and it carries the server-file block's entries, leaving out those of a browser block, which the index ban covers by reporting every statement that could
   * hold them. The block scoped to the test helpers and their tests under src/types reports each such file whole through no-restricted-syntax, so a helper sits beside
   * the production module that constructs its value, and no later block reaches those files. A block's setting for a rule replaces an earlier block's, so each carries
   * the entries the preset sets for the files it reaches, at the preset's severity there, but for the index and helper blocks, which set every entry they carry at error,
   * the severity their own bans report at.
   */
  extraConfigs: [
    {

      files: [ "src/**/*.ts", "test/**/*.ts" ],
      rules: {

        "@typescript-eslint/dot-notation": [ "warn", { allowIndexSignaturePropertyAccess: true } ],
        "dot-notation": "off"
      }
    },
    {

      files: [ "src/**/*.test.ts", "test/**/*.test.ts", "test/browser/**/*.browser.ts" ],
      rules: {

        "@typescript-eslint/no-floating-promises": "off",
        "@typescript-eslint/no-non-null-assertion": "off"
      }
    },
    {

      files: [ "src/**/*.ts", "test/**/*.ts" ],
      ignores: [ "src/testing/**/*.ts", "src/testing.helpers.ts" ],
      rules: {

        "no-restricted-imports": [ "error", { patterns: testingSubmoduleImports } ]
      }
    },
    {

      files: [ "src/**/*.ts", "test/**/*.ts" ],
      plugins: { prismcast: prismcastPlugin },
      rules: {

        "prismcast/capture-entry-only": "error",
        "prismcast/capture-imports-inward": "error"
      }
    },
    {

      files: [ "eslint.config.mjs", "src/**/*.ts", "test/**/*.ts" ],
      plugins: { prismcast: prismcastPlugin },
      rules: {

        "prismcast/header-blank-line": "error"
      }
    },
    {

      files: ["src/**/*.ts"],
      ignores: nodeRuntimeIgnores,
      plugins: { prismcast: prismcastPlugin },
      rules: {

        "prismcast/clock-port": "error"
      }
    },
    {

      files: ["src/**/*.ts"],
      ignores: nodeRuntimeIgnores,
      plugins: { prismcast: prismcastPlugin },
      rules: {

        "prismcast/config-write-entry": "error"
      }
    },
    {

      files: ["src/**/*.ts"],
      ignores: nodeRuntimeIgnores,
      plugins: { prismcast: prismcastPlugin },
      rules: {

        "prismcast/log-format-arguments": "error"
      }
    },
    {

      files: ["src/**/*.ts"],
      ignores: [ ...testOnlyIgnores, ...browserRunIgnores ],
      plugins: { prismcast: prismcastPlugin },
      rules: {

        "prismcast/no-window-open": "error"
      }
    },
    {

      files: browserShipped,
      ignores: testOnlyIgnores,
      rules: {

        "@typescript-eslint/no-restricted-imports": "off"
      }
    },
    {

      files: ["src/**/*.ts"],
      ignores: testOnlyIgnores,
      plugins: { prismcast: prismcastPlugin },
      rules: {

        "prismcast/webui-imports": "error"
      }
    },
    {

      files: ["src/**/*.ts"],
      ignores: [ ...testOnlyIgnores, ...browserShipped ],
      rules: {

        "no-restricted-syntax": [ ...commonRules["no-restricted-syntax"], ...markupCasts ]
      }
    },
    {

      files: browserShipped,
      ignores: [ ...testOnlyIgnores, "src/utils/rules/markup.shared.ts", "src/webui/kit/dom.ts" ],
      rules: {

        "no-restricted-syntax": [ ...webuiRules["no-restricted-syntax"], ...markupCasts, ...markupSinks ]
      }
    },
    {

      files: ["src/utils/rules/markup.shared.ts"],
      rules: {

        "no-restricted-syntax": [ ...webuiRules["no-restricted-syntax"], ...markupSinks ]
      }
    },
    {

      files: ["src/webui/kit/dom.ts"],
      rules: {

        "no-restricted-syntax": [ ...webuiRules["no-restricted-syntax"], ...markupCasts ]
      }
    },
    {

      files: ["src/**/index.ts"],
      ignores: ["src/index.ts"],
      rules: {

        "no-restricted-syntax": [ "error", ...commonRules["no-restricted-syntax"].slice(1), ...markupCasts, ...indexStatements ]
      }
    },
    {

      files: [ "src/types/**/*.helpers.ts", "src/types/**/*.helpers.test.ts" ],
      rules: {

        "no-restricted-syntax": [ "error", ...commonRules["no-restricted-syntax"].slice(1), ...helpersInTypes ]
      }
    }
  ],

  js: ["eslint.config.mjs"],
  ts: [ "src/**/*.ts", "test/**/*.ts" ],
  webui: browserShipped
});
