/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * generators.ts: Platform-specific service file generators for PrismCast.
 *
 * Each generator factory is a pure orchestrator over a GeneratorIO. The default I/O wiring lives in generators.context.ts; production callers go through
 * getServiceGenerator() which uses createDefaultGeneratorIO() under the hood. Tests construct GeneratorIO literals inline so install/uninstall/start/stop run
 * against fakes that record subprocess invocations and file writes without spawning real launchctl/systemctl/powershell.exe.
 */

import { BOOTSTRAP_ENV_VARS, resolveDataDir } from "../config/paths.ts";
import { GRACEFUL_TASK_STOP, SERVICE_STOP, composePowerShellCommand, indent, powerShellLiteral } from "./powershell.ts";
import type { Platform, ServiceManager } from "../utils/platform.ts";
import { SERVICE_ID, SERVICE_NAME } from "../identity.ts";
import { escapeXml, unescapeXml } from "../utils/index.ts";
import { getNodeExecutablePath, getPrismCastEntryPoint, getPrismCastWorkingDirectory } from "../utils/platform.ts";
import { CONFIG_METADATA } from "../config/settings/settingsCatalog.ts";
import type { Nullable } from "../types/index.ts";
import type { ProcessInfo } from "../utils/index.ts";
import { createDefaultGeneratorIO } from "./generators.context.ts";
import path from "node:path";

/* These generators create platform-specific service definitions that allow PrismCast to run as a managed service. Each generator produces the appropriate
 * configuration format for its service manager (launchd plist for macOS, systemd unit for Linux, Task Scheduler task for Windows), and owns every file it writes
 * and every external call it makes through the injected GeneratorIO.
 *
 * The interface exposes a single install(definition) entry point. Callers build a ServiceDefinition from the platform helpers and hand it to the generator; the
 * generator decides how to realize it. This keeps the caller free of platform-specific file-count or file-format concerns, and lets each generator remain
 * internally cohesive.
 *
 * Key features of the generated services:
 * - Auto-start at user login (user-level service, no root or UAC required).
 * - Auto-restart on crash (KeepAlive/Restart=always/RestartOnFailure).
 * - Normal scheduling priority (launchd ProcessType Interactive, Task Scheduler priority 4). systemd applies no throttle to a user unit, so the unit sets none.
 * - PRISMCAST_SERVICE=1 environment variable for service detection.
 * - Stdout/stderr capture to the data directory (launchd StandardOutPath/StandardErrorPath, Windows Start-Process stream redirection). Linux defers to the systemd
 *   journal, which is the native logging surface on that platform.
 *
 * All external tool invocations are genuinely asynchronous (promisified execFile, fsPromises) so that install/start/stop/uninstall honor their Promise<void>
 * contracts and do not block the event loop during multi-second operations such as the Windows task-state poll. The one synchronous invocation is the process
 * listing the Windows generator takes ahead of a script that stops its task, because the process-inspector port it goes through is synchronous.
 */

/**
 * The runtime I/O context each generator consumes. Models the entire boundary between generator orchestration logic and real subprocess + filesystem I/O.
 * Production wires it through createDefaultGeneratorIO (in generators.context.ts); tests pass an IO literal whose execFile/mkdir/writeFile/etc. are fakes that
 * record their inputs and return synthetic results.
 *
 * The getPlatform accessor and the getServiceFilePath/getServiceFileDirectory accessors are bundled here too so that generator selection and path resolution
 * flow through the same injection point - tests can simulate any platform without touching process.platform or the data-dir helpers.
 */
export interface GeneratorIO {

  // Async filesystem access check. Resolves on success; throws (any error) when the path is not accessible.
  readonly access: (path: string) => Promise<void>;

  // Subprocess runner. Resolves with stdout+stderr as utf8 strings on success; throws on non-zero exit. The thrown Error has stdout/stderr properties when the
  // child wrote to those streams, mirroring the shape Node's promisified execFile produces so runAndSurfaceStderr can extract diagnostic detail.
  readonly execFile: (file: string, args: string[]) => Promise<{ stderr: string; stdout: string }>;

  // Synchronous filesystem existence check. Used by readInstalledService and detectStalePaths where the synchronous shape simplifies the path-comparison logic.
  readonly existsSync: (path: string) => boolean;

  // The detected platform. Drives generator selection and the format-specific branches of readInstalledService.
  readonly getPlatform: () => Platform;

  // The directory where the platform's service file is installed (~/Library/LaunchAgents on macOS, ~/.config/systemd/user on Linux, the data dir on Windows).
  readonly getServiceFileDirectory: () => string;

  // The absolute path to the platform's service file (.plist, .service, or .ps1).
  readonly getServiceFilePath: () => string;

  // The process-table snapshot the Windows generator reads to find the node its task's launcher started, so a script that stops the task can ask that node to
  // shut down first.
  readonly listProcesses: () => ProcessInfo[];

  // Async directory creation with recursive: true semantics.
  readonly mkdir: (path: string, options: { recursive: boolean }) => Promise<void>;

  // Synchronous file read returning utf8 string content. Used by readInstalledService to parse the service file format.
  readonly readFileSync: (path: string) => string;

  // Async file/path removal with force: true semantics (no error when the path is missing).
  readonly rm: (path: string, options: { force: boolean }) => Promise<void>;

  // Async file write with utf8 encoding. Used by every generator's install method to write the platform-specific service file.
  readonly writeFile: (path: string, content: string) => Promise<void>;
}

/**
 * Structured description of the service to install. Each generator consumes this and realizes it in whatever file(s) and registration calls its platform requires.
 */
export interface ServiceDefinition {

  // The absolute path to PrismCast's entry point (dist/index.js).
  readonly entryPoint: string;

  // Environment variables to set when the service runs. PRISMCAST_SERVICE=1 is always included.
  readonly envVars: Readonly<Record<string, string>>;

  // Absolute path to the directory where service stdout/stderr logs should be written (where the platform supports redirection).
  readonly logsDir: string;

  // Absolute path to the Node.js executable.
  readonly nodePath: string;

  // Absolute working directory for the service process.
  readonly workingDir: string;
}

/**
 * Interface for platform-specific service generators. Each implementation owns all I/O and external tool invocations for its platform.
 */
export interface ServiceGenerator {

  // Install the service from its structured definition. The generator writes any support files and registers the service with its platform's service manager.
  install(definition: ServiceDefinition): Promise<void>;

  // Check if the service is currently installed.
  isInstalled(): Promise<boolean>;

  // Check if the service is currently running.
  isRunning(): Promise<boolean>;

  // The platform this generator is for.
  platform: Platform;

  // The service manager type.
  serviceManager: ServiceManager;

  // Start the service.
  start(): Promise<void>;

  // Stop the service.
  stop(): Promise<void>;

  // Uninstall the service (deregister and remove any support files).
  uninstall(): Promise<void>;
}

/**
 * Runs an asynchronous child_process call and, on failure, re-throws an Error whose message includes the trimmed stderr text captured from the failed child and
 * whose cause chain points back at the original Error. Without the stderr enrichment, execFile/exec failures surface to users as a generic "Command failed: ..."
 * line while the actual diagnostic - written by the child to stderr - is left on the Error's unread stderr Buffer. Attaching the original via Error.cause
 * preserves the original stack and structured properties (code, signal, stdout, stderr) for any programmatic consumer.
 * @param description - A short human-readable label describing what was attempted; prepended to the error message.
 * @param run - The child_process thunk to execute.
 */
async function runAndSurfaceStderr(description: string, run: () => Promise<unknown>): Promise<void> {

  try {

    await run();
  } catch(error) {

    if(!(error instanceof Error)) {

      throw error;
    }

    const raw = (error as { stderr?: unknown }).stderr;
    const detail = (Buffer.isBuffer(raw) ? raw.toString("utf8") : ((typeof raw === "string") ? raw : "")).trim();

    throw new Error(description + ": " + ((detail.length > 0) ? detail : error.message), { cause: error });
  }
}

/**
 * Returns the service definition's environment variables as a deterministically ordered array of [key, value] entries. Consumed by every generator to produce
 * byte-stable output across regenerations, for clean diffs when users inspect the generated files across upgrades.
 * @param envVars - The environment variable map to order.
 * @returns The entries sorted alphabetically by key.
 */
function sortedEnvEntries(envVars: Readonly<Record<string, string>>): [string, string][] {

  return Object.entries(envVars).toSorted(([a], [b]) => a.localeCompare(b));
}

/**
 * Checks whether a file exists using the async fs API via the supplied IO. Replaces fs.existsSync in async method bodies so the Promise<boolean> return type is
 * backed by real I/O rather than a synchronous call papered over with an eslint-disable comment.
 * @param io - The generator I/O context.
 * @param filePath - The absolute path to check.
 * @returns True if the file exists and is accessible, false otherwise.
 */
async function fileExists(io: GeneratorIO, filePath: string): Promise<boolean> {

  try {

    await io.access(filePath);

    return true;
  } catch {

    return false;
  }
}

/* Generates a launchd property list (plist) file for macOS. The plist is installed to ~/Library/LaunchAgents/ and configured with:
 * - RunAtLoad: Start when user logs in.
 * - KeepAlive: Restart automatically if the process exits.
 * - ProcessType: Interactive runs the job free of launchd's default CPU and I/O throttling, which would otherwise reach every process the service starts,
 *   Chrome's capture among them.
 * - StandardOutPath/StandardErrorPath: Capture stdout/stderr to the data directory.
 */

/* The plist environment codec: plistEnvironmentEntries writes the EnvironmentVariables dict's entries and readPlistEnvironment reads them back, and they live
 * side by side because they are exact inverses. Every key and value is XML-escaped on the way out and decoded on the way in, and a variable may be set to an
 * empty value, so the reader takes an empty string element as readily as a filled one.
 */

/**
 * Writes the EnvironmentVariables dict's entries, a key element and a string element for each variable.
 * @param envVars - The environment variables to write.
 * @returns The dict's entries as plist lines.
 */
function plistEnvironmentEntries(envVars: Readonly<Record<string, string>>): string {

  return sortedEnvEntries(envVars)
    .map(([ key, value ]) => [ "      <key>" + escapeXml(key) + "</key>", "      <string>" + escapeXml(value) + "</string>" ].join("\n"))
    .join("\n");
}

/**
 * Reads a plist's EnvironmentVariables dict back into the variables it sets.
 * @param content - The plist text.
 * @returns Each variable the dict sets, or an empty record when the plist has no EnvironmentVariables dict.
 */
function readPlistEnvironment(content: string): Record<string, string> {

  const start = content.indexOf("<key>EnvironmentVariables</key>");

  if(start === -1) {

    return {};
  }

  // The dict holds only key and string pairs, so the first closing dict tag after its key ends it, and a file cut off inside the dict is read to its end.
  const end = content.indexOf("</dict>", start);
  const dict = content.slice(start, (end === -1) ? undefined : end);

  return Object.fromEntries(dict.matchAll(/<key>([^<]*)<\/key>\s*<string>([^<]*)<\/string>/g)
    .map((match): [string, string] => [ unescapeXml(match[1] ?? ""), unescapeXml(match[2] ?? "") ]));
}

/**
 * Creates a launchd service generator for macOS.
 * @param io - The generator I/O context.
 * @returns A ServiceGenerator for launchd.
 */
function createLaunchdGenerator(io: GeneratorIO): ServiceGenerator {

  /**
   * Builds the plist XML from a service definition.
   * @param definition - The service definition to serialize.
   * @returns The plist content as a UTF-8 string.
   */
  function generatePlist(definition: ServiceDefinition): string {

    return [
      "<?xml version=\"1.0\" encoding=\"UTF-8\"?>",
      "<!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" \"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">",
      "<plist version=\"1.0\">",
      "<dict>",
      "  <key>Label</key>",
      "  <string>" + escapeXml(SERVICE_ID) + "</string>",
      "",
      "  <key>ProgramArguments</key>",
      "  <array>",
      "    <string>" + escapeXml(definition.nodePath) + "</string>",
      "    <string>" + escapeXml(definition.entryPoint) + "</string>",
      "  </array>",
      "",
      "  <key>WorkingDirectory</key>",
      "  <string>" + escapeXml(definition.workingDir) + "</string>",
      "",
      "  <key>EnvironmentVariables</key>",
      "  <dict>",
      plistEnvironmentEntries(definition.envVars),
      "  </dict>",
      "",
      "  <key>RunAtLoad</key>",
      "  <true/>",
      "",
      "  <key>KeepAlive</key>",
      "  <true/>",
      "",
      "  <key>ProcessType</key>",
      "  <string>Interactive</string>",
      "",
      "  <key>StandardOutPath</key>",
      "  <string>" + escapeXml(path.join(definition.logsDir, "service-stdout.log")) + "</string>",
      "",
      "  <key>StandardErrorPath</key>",
      "  <string>" + escapeXml(path.join(definition.logsDir, "service-stderr.log")) + "</string>",
      "</dict>",
      "</plist>",
      ""
    ].join("\n");
  }

  /**
   * Loads the service file into launchd, unloading any definition already loaded first. A `launchctl load -w` of a job that is already loaded (after a crash, an
   * upgrade or on a reinstall) leaves the loaded definition in effect and still exits 0, so without the unload the freshly written file would never take effect
   * and nothing would report it. The unload fails when nothing is loaded, as on a first install or after a stop, so its failure is ignored.
   * @param installPath - The absolute path to the plist.
   */
  async function reloadServiceFile(installPath: string): Promise<void> {

    try {

      await io.execFile("launchctl", [ "unload", installPath ]);
    } catch {

      // Ignore - may not be loaded.
    }

    await runAndSurfaceStderr("launchctl load failed", async () => io.execFile("launchctl", [ "load", "-w", installPath ]));
  }

  return {

    async install(definition: ServiceDefinition): Promise<void> {

      const installPath = io.getServiceFilePath();
      const installDir = io.getServiceFileDirectory();

      // Ensure directories exist.
      await io.mkdir(installDir, { recursive: true });
      await io.mkdir(definition.logsDir, { recursive: true });

      // Write the plist.
      await io.writeFile(installPath, generatePlist(definition));

      // Install also serves reinstallation, so the plist is loaded through the reload that replaces any definition already loaded.
      await reloadServiceFile(installPath);
    },

    async isInstalled(): Promise<boolean> {

      return fileExists(io, io.getServiceFilePath());
    },

    async isRunning(): Promise<boolean> {

      try {

        // launchctl list emits tab-separated rows: "PID\tStatus\tLabel". We find the row for this service and parse the PID from the first column. A PID of "-"
        // means the service is loaded but not actively running.
        const { stdout } = await io.execFile("launchctl", ["list"]);
        const line = stdout.split("\n").find((row) => row.includes(SERVICE_ID));

        if(!line) {

          return false;
        }

        const pid = line.trim().split("\t")[0];

        return (pid !== "-") && !Number.isNaN(Number(pid));
      } catch {

        return false;
      }
    },

    platform: "darwin",

    serviceManager: "launchd",

    async start(): Promise<void> {

      await reloadServiceFile(io.getServiceFilePath());
      await runAndSurfaceStderr("launchctl start failed", async () => io.execFile("launchctl", [ "start", SERVICE_ID ]));
    },

    async stop(): Promise<void> {

      await runAndSurfaceStderr("launchctl unload failed", async () => io.execFile("launchctl", [ "unload", io.getServiceFilePath() ]));
    },

    async uninstall(): Promise<void> {

      const installPath = io.getServiceFilePath();

      // Unload the service first.
      try {

        await io.execFile("launchctl", [ "unload", installPath ]);
      } catch {

        // Ignore errors if the service was not loaded.
      }

      // Remove the plist file.
      await io.rm(installPath, { force: true });
    }
  };
}

/* Generates a systemd user service unit file for Linux. The unit is installed to ~/.config/systemd/user/ and configured with:
 * - Restart=always: Restart automatically if the process exits.
 * - RestartSec=5: Wait 5 seconds before restarting.
 * - KillMode=mixed: A stop or restart sends SIGTERM to node alone and SIGKILLs whatever is left once node has exited, so PrismCast's exit sequence closes Chrome itself.
 * - WantedBy=default.target: Start when user session begins.
 *
 * Linux deliberately does not redirect stdout/stderr to files - systemd captures them to the journal, which is the native Linux logging surface (journalctl
 * --user -u prismcast).
 */

/* The ExecStart codec: quoteUnitValue writes a field and parseExecStartFields reads it back, and they live side by side because they are exact inverses. ExecStart
 * is a space-separated command line, so an installation path containing a space would otherwise split into extra arguments with no way to tell which boundary was
 * real. Quoting both fields removes that ambiguity. The reader accepts the bare, unquoted grammar as well, because unit files sitting on disk carry it and an
 * upgrade has to read the unit it is about to replace.
 */

/**
 * Quotes a single ExecStart field per systemd's unit-file escaping rules.
 * @param value - The path to write into the ExecStart line.
 * @returns The value wrapped in double quotes with every character systemd gives meaning to escaped.
 */
function quoteUnitValue(value: string): string {

  /* One pass over the four characters that carry meaning inside a quoted field. A backslash and a double quote are escaped with a backslash; a percent (a
   * specifier such as %n) and a dollar (a variable such as $FOO) are escaped by doubling, because systemd expands both inside double quotes exactly as it does
   * outside them. A single pass avoids the ordering trap of chained replacements, where a later pass re-escapes the backslashes an earlier one introduced.
   */
  const escaped = value.replaceAll(/[\\"%$]/g, (character) => ((character === "%") || (character === "$")) ? (character + character) : ("\\" + character));

  return "\"" + escaped + "\"";
}

/**
 * Reads an ExecStart value into the two paths it carries, accepting both the quoted grammar quoteUnitValue writes and the bare grammar of units already on disk.
 * @param execStart - The ExecStart value with its "ExecStart=" prefix already stripped.
 * @returns The node path and entry point, or null when the value does not hold exactly two non-empty fields.
 */
function parseExecStartFields(execStart: string): Nullable<ServicePaths> {

  const fields: string[] = [];
  let index = 0;

  while(index < execStart.length) {

    // Runs of spaces separate fields and carry no content of their own.
    if(execStart.charAt(index) === " ") {

      index++;

      continue;
    }

    let field = "";

    if(execStart.charAt(index) === "\"") {

      index++;

      /* A quoted field runs to the next unescaped quote, decoding as it scans. Decoding during the scan rather than afterwards is what keeps a path ending in a
       * backslash unambiguous: the escaped backslash is consumed as one unit, so the quote that follows it closes the field instead of being read as the
       * character it escapes.
       */
      let closed = false;

      while(index < execStart.length) {

        const character = execStart.charAt(index);

        if(character === "\"") {

          closed = true;
          index++;

          break;
        }

        const next = execStart.charAt(index + 1);

        if((character === "\\") && ((next === "\\") || (next === "\""))) {

          field += next;
          index += 2;

          continue;
        }

        if((next === character) && ((character === "%") || (character === "$"))) {

          field += character;
          index += 2;

          continue;
        }

        field += character;
        index++;
      }

      // An unterminated quote leaves everything after it ambiguous, so the whole value is malformed.
      if(!closed) {

        return null;
      }
    } else {

      // A bare field runs to the first space.
      while((index < execStart.length) && (execStart.charAt(index) !== " ")) {

        field += execStart.charAt(index);
        index++;
      }
    }

    fields.push(field);
  }

  const [ nodePath, entryPoint ] = fields;

  /* ExecStart carries exactly the node binary and the entry point. Any other count is ambiguous - a bare path holding a space yields a third token, and nothing
   * in the line says where the real boundary was - so we answer null rather than a guess. Both callers already handle null: the restart path regenerates the
   * unit, and the status path stays quiet instead of printing a stale-path warning built from paths it cannot trust.
   */
  if((fields.length !== 2) || !nodePath || !entryPoint) {

    return null;
  }

  return { entryPoint, nodePath };
}

/* The unit environment codec: unitEnvironmentLines writes one Environment= line per variable and readUnitEnvironment reads them back, and they live side by
 * side because they are exact inverses. The writer joins each key to its value with an equals sign, so the reader splits each line at its first equals sign
 * and a value holding equals signs of its own comes back whole.
 */

/**
 * Writes one Environment= line for each variable.
 * @param envVars - The environment variables to write.
 * @returns The unit's Environment= lines.
 */
function unitEnvironmentLines(envVars: Readonly<Record<string, string>>): string {

  // Unlike the plist codec's escapeXml calls and the launcher codec's powerShellLiteral quoting, these values are wrapped in double quotes without further
  // escaping. They come only from operator-controlled environment variables (PATH and the CONFIG_METADATA-declared allowlist), read from the shell at install
  // or from the unit a rebuild replaces, never from arbitrary or network-supplied input, so no additional escaping is required here.
  return sortedEnvEntries(envVars).map(([ key, value ]) => "Environment=\"" + key + "=" + value + "\"").join("\n");
}

/**
 * Reads a unit's Environment= lines back into the variables they set.
 * @param content - The unit file text.
 * @returns Each variable the unit sets, or an empty record when it has no Environment= line.
 */
function readUnitEnvironment(content: string): Record<string, string> {

  return Object.fromEntries(content.matchAll(/^Environment="([^=]*)=(.*)"$/gm).map((match): [string, string] => [ match[1] ?? "", match[2] ?? "" ]));
}

/**
 * Creates a systemd service generator for Linux.
 * @param io - The generator I/O context.
 * @returns A ServiceGenerator for systemd.
 */
function createSystemdGenerator(io: GeneratorIO): ServiceGenerator {

  /**
   * Builds the systemd unit file from a service definition.
   * @param definition - The service definition to serialize.
   * @returns The unit file content as a UTF-8 string.
   */
  function generateUnit(definition: ServiceDefinition): string {

    return [
      "[Unit]",
      "Description=" + SERVICE_NAME + " Streaming Server",
      "After=network.target",
      "",
      "[Service]",
      "Type=simple",
      "ExecStart=" + quoteUnitValue(definition.nodePath) + " " + quoteUnitValue(definition.entryPoint),
      "WorkingDirectory=" + definition.workingDir,
      "Restart=always",
      "RestartSec=5",
      "KillMode=mixed",
      unitEnvironmentLines(definition.envVars),
      "",
      "[Install]",
      "WantedBy=default.target",
      ""
    ].join("\n");
  }

  return {

    async install(definition: ServiceDefinition): Promise<void> {

      const installPath = io.getServiceFilePath();
      const installDir = io.getServiceFileDirectory();

      // Ensure directories exist.
      await io.mkdir(installDir, { recursive: true });
      await io.mkdir(definition.logsDir, { recursive: true });

      // Write the unit file.
      await io.writeFile(installPath, generateUnit(definition));

      // Reload systemd to pick up the new unit file.
      try {

        await io.execFile("systemctl", [ "--user", "daemon-reload" ]);
      } catch {

        // Ignore if systemctl isn't available (shouldn't happen on systemd systems).
      }

      /* Enable the unit so it comes up at login, then bring it up now. The verb is restart rather than start because install also serves reinstallation: on an
       * inactive unit restart does exactly what start does, and on a unit that is already running it replaces the process so the service runs against the unit
       * definition daemon-reload has just loaded. A start would report success and leave the old process in place against the old definition.
       */
      await runAndSurfaceStderr("systemctl enable failed", async () => io.execFile("systemctl", [ "--user", "enable", "prismcast.service" ]));
      await runAndSurfaceStderr("systemctl restart failed", async () => io.execFile("systemctl", [ "--user", "restart", "prismcast.service" ]));
    },

    async isInstalled(): Promise<boolean> {

      return fileExists(io, io.getServiceFilePath());
    },

    async isRunning(): Promise<boolean> {

      try {

        const { stdout } = await io.execFile("systemctl", [ "--user", "is-active", "prismcast.service" ]);

        return stdout.trim() === "active";
      } catch {

        return false;
      }
    },

    platform: "linux",

    serviceManager: "systemd",

    async start(): Promise<void> {

      await runAndSurfaceStderr("systemctl start failed", async () => io.execFile("systemctl", [ "--user", "start", "prismcast.service" ]));
    },

    async stop(): Promise<void> {

      await runAndSurfaceStderr("systemctl stop failed", async () => io.execFile("systemctl", [ "--user", "stop", "prismcast.service" ]));
    },

    async uninstall(): Promise<void> {

      const installPath = io.getServiceFilePath();

      // Stop and disable the service.
      try {

        await io.execFile("systemctl", [ "--user", "stop", "prismcast.service" ]);
      } catch {

        // Ignore if not running.
      }

      try {

        await io.execFile("systemctl", [ "--user", "disable", "prismcast.service" ]);
      } catch {

        // Ignore if not enabled.
      }

      // Remove the unit file.
      await io.rm(installPath, { force: true });

      // Reload systemd.
      try {

        await io.execFile("systemctl", [ "--user", "daemon-reload" ]);
      } catch {

        // Ignore.
      }
    }
  };
}

/* Registers a Windows Task Scheduler task for PrismCast. The architecture is:
 *
 * - One support file: a PowerShell launcher (.ps1) that sets environment variables and spawns node with stdout/stderr redirected to the data directory. The
 *   launcher serves the same role as the macOS plist's EnvironmentVariables dict and the systemd unit's Environment= lines - it is the persistent, human-readable
 *   definition of the service's runtime.
 *
 * - One registration mechanism: the PowerShell ScheduledTasks module (Register-ScheduledTask, Start-ScheduledTask, etc.), which is the Task Scheduler 2.0 COM
 *   surface exposed as typed cmdlets. We do not emit Task Scheduler XML and we do not invoke schtasks.exe. That choice eliminates the MSXML encoding dialect, the
 *   shell-quoting hazards of schtasks /TR, and the need to get the Task XML schema's element order exactly right.
 *
 * - Task Scheduler spawns `powershell.exe -NoProfile -NonInteractive -WindowStyle Hidden -ExecutionPolicy Bypass -File "<launcher.ps1>"`. PowerShell with
 *   -WindowStyle Hidden suppresses the console window natively on Windows 10+, so no .vbs launcher is needed. VBScript was deprecated by Microsoft in 2024.
 *
 * Every generator operation runs PowerShell through invokePowerShell(), whose command is composed by service/powershell.ts. Values flow through Node's execFile
 * without shell interpretation, and inside the PowerShell command string the one escape is the single-quote doubling powerShellLiteral() performs.
 */

/**
 * Builds a PowerShell invocation as a function bound to the supplied IO. The scriptBody is expected to declare its inputs via a param() clause at the top;
 * composePowerShellCommand() appends each argument after the script block as a single-quoted literal, so PowerShell's own parser binds them to the declared
 * parameters, and powerShellLiteral()'s doc states why that one escape is the only one a value needs. Node's execFile then passes the composed command string
 * to powershell.exe as a single UTF-16 argv element, bypassing cmd.exe entirely and eliminating shell-level quoting concerns.
 *
 * On failure, any stderr text that PowerShell wrote (e.g., a cmdlet's error record) is folded into the thrown Error's message by runAndSurfaceStderr, and the
 * original Error is attached via the cause chain so programmatic consumers retain access to the structured failure details.
 * @param io - The generator I/O context.
 * @returns A function that runs a PowerShell script body with the given positional arguments.
 */
function makePowerShellInvoker(io: GeneratorIO): (scriptBody: string, args?: string[]) => Promise<void> {

  return async (scriptBody: string, args: string[] = []): Promise<void> => {

    const command = composePowerShellCommand(scriptBody, args);

    await runAndSurfaceStderr("PowerShell invocation failed",
      async () => io.execFile("powershell.exe", [ "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-Command", command ]));
  };
}

/* Script bodies for Task Scheduler operations. Each script is a self-contained PowerShell block that reads its inputs from positional parameters - never from string
 * interpolation or inline variables - so that Node-side argument quoting is always the single-quoted-literal escape and nothing else.
 */

/* Registers (or replaces) the PrismCast Task Scheduler task. Its positional parameters are the task name, the absolute path to the launcher .ps1 file, and the
 * server's and the launcher's PIDs, each empty when no running launcher with its node was found.
 *
 * The first step asks any currently-running instance of the existing task to shut down through a console break and waits for it to exit, then stops the task
 * and waits for its process to actually terminate before we replace the definition. Two Microsoft-documented facts make this wait necessary: Stop-ScheduledTask
 * initiates the stop but returns before the process has exited (there is no -Wait switch and no builtin completion primitive), and "You can make changes to a
 * task definition even if an instance of the task is running. The changes do not affect the current instance." (Set-ScheduledTask docs, which applies equally
 * to Register-ScheduledTask -Force). Without the poll loop, `prismcast service install --force` on a running service would leave the old node process holding
 * port 5589 while Start-ScheduledTask spawns a new node that fails to bind, triggering the 1-minute RestartOnFailure backoff and silently delaying the service
 * becoming available for up to three minutes.
 *
 * The break, the stop, the poll and the launcher wait are GRACEFUL_TASK_STOP from service/powershell.ts, whose doc states each wait's bound and what a break
 * that cannot be sent falls through to. The script composes it without the disable SERVICE_STOP adds, because the registration that follows rewrites the task
 * and the install then starts it.
 *
 * The action invokes powershell.exe with -WindowStyle Hidden and -File pointing at the launcher. -ExecutionPolicy Bypass is the Microsoft-documented pattern for
 * installer-scripted scenarios - it disables the interactive-use execution policy gate without globally weakening script security on the machine.
 *
 * The trigger fires at user logon. The principal runs the task as the current user with Interactive logon and Limited (LeastPrivilege) run level, mirroring the
 * user-scoped semantics of launchd user agents and systemd --user units. On workgroup machines where USERDOMAIN is not set, we fall back to COMPUTERNAME.
 *
 * Settings express unlimited execution time (PT0S), battery-friendly behavior, ignore-new-instance policy, automatic restart on failure, and normal priority (4) in
 * place of Task Scheduler's below-normal default (7), which every process the task starts would inherit, node and Chrome among them.
 */
const WINDOWS_REGISTER_SCRIPT = [
  "param($TaskName, $Launcher, $ServerPid, $LauncherPid)",
  "$existing = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue",
  "if($existing) {",
  ...indent(GRACEFUL_TASK_STOP, 1),
  "}",
  "$userId = $env:USERDOMAIN + '\\' + $env:USERNAME",
  "if(-not $env:USERDOMAIN) { $userId = $env:COMPUTERNAME + '\\' + $env:USERNAME }",
  "$taskArg = '-NoProfile -NonInteractive -WindowStyle Hidden -ExecutionPolicy Bypass -File \"' + $Launcher + '\"'",
  "$action = New-ScheduledTaskAction -Execute 'powershell.exe' -Argument $taskArg",
  "$trigger = New-ScheduledTaskTrigger -AtLogOn -User $userId",
  "$settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -ExecutionTimeLimit (New-TimeSpan -Seconds 0) " +
    "-MultipleInstances IgnoreNew -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1) -Priority 4",
  "$principal = New-ScheduledTaskPrincipal -UserId $userId -LogonType Interactive -RunLevel Limited",
  "Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $trigger -Settings $settings -Principal $principal -Force | Out-Null"
].join("\n");

/* Stops the service through SERVICE_STOP, as the launchd and systemd uninstalls stop theirs first, then unregisters the task. Its positional parameters are the
 * task name and the server's and the launcher's PIDs, each empty when no running launcher with its node was found.
 */
const WINDOWS_UNREGISTER_SCRIPT = [
  "param($TaskName, $ServerPid, $LauncherPid)",
  ...SERVICE_STOP,
  "Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false -ErrorAction SilentlyContinue | Out-Null"
].join("\n");

/* Starts the task, re-enabling it first in case a previous stop() call left it disabled. Takes the task name as its sole parameter.
 */
const WINDOWS_START_SCRIPT = [
  "param($TaskName)",
  "Enable-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue | Out-Null",
  "Start-ScheduledTask -TaskName $TaskName | Out-Null"
].join("\n");

/* Stops the task through SERVICE_STOP. It disables the task first to prevent the RestartOnFailure policy from re-launching the process after we stop it, then
 * asks the running PrismCast to shut down through a console break and waits for it to exit ahead of Task Scheduler's own stop. Enable-ScheduledTask in
 * WINDOWS_START_SCRIPT re-enables the task. Its positional parameters are the task name and the server's and the launcher's PIDs, each empty when no running
 * launcher with its node was found.
 */
const WINDOWS_STOP_SCRIPT = [
  "param($TaskName, $ServerPid, $LauncherPid)",
  ...SERVICE_STOP
].join("\n");

/* Exits 0 if the task is registered, 1 otherwise. Takes the task name as its sole parameter.
 */
const WINDOWS_IS_INSTALLED_SCRIPT = [
  "param($TaskName)",
  "if(Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue) { exit 0 } else { exit 1 }"
].join("\n");

/* Exits 0 if the task's State property is 'Running', 1 otherwise. Takes the task name as its sole parameter.
 */
const WINDOWS_IS_RUNNING_SCRIPT = [
  "param($TaskName)",
  "$task = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue",
  "if($task -and ($task.State -eq 'Running')) { exit 0 } else { exit 1 }"
].join("\n");

/* The launcher environment codec: launcherEnvironmentLines writes one $env: assignment per variable and readLauncherEnvironment reads them back, and they live
 * side by side because they are exact inverses. Each value is written as a single-quoted literal through powerShellLiteral, so the reader takes a literal to
 * its closing quote, reading a doubled quote inside it as part of the value, and then undoes the doubling.
 */

/**
 * Writes one $env: assignment for each variable.
 * @param envVars - The environment variables to write.
 * @returns The launcher's $env: lines.
 */
function launcherEnvironmentLines(envVars: Readonly<Record<string, string>>): string[] {

  return sortedEnvEntries(envVars).map(([ key, value ]) => "$env:" + key + " = " + powerShellLiteral(value));
}

/**
 * Reads a launcher's $env: assignments back into the variables they set.
 * @param content - The launcher text.
 * @returns Each variable the launcher sets, or an empty record when it has no $env: assignment.
 */
function readLauncherEnvironment(content: string): Record<string, string> {

  return Object.fromEntries(content.matchAll(/^\$env:([^ ]+) = '((?:[^']|'')*)'$/gm)
    .map((match): [string, string] => [ match[1] ?? "", (match[2] ?? "").replaceAll("''", "'") ]));
}

/**
 * Creates a Windows Task Scheduler generator.
 * @param io - The generator I/O context.
 * @returns A ServiceGenerator for Windows Task Scheduler.
 */
function createWindowsSchedulerGenerator(io: GeneratorIO): ServiceGenerator {

  const taskName = SERVICE_NAME;
  const invokePowerShell = makePowerShellInvoker(io);

  /**
   * Generates the PowerShell launcher script (.ps1) that Task Scheduler will invoke at user logon. The launcher sets environment variables and spawns node via
   * Start-Process, with stdout and stderr redirected to separate log files in the data directory. Start-Process binds the child's stream file descriptors directly
   * to the output files, so PowerShell's host-level encoding conversions never touch the stream - node's raw UTF-8 bytes land unchanged in the log file.
   *
   * Path and value embedding uses PowerShell single-quoted string literals, which are fully literal (no interpolation, no backslash escapes). The only escape
   * needed is doubling any internal single-quote character. Windows filesystem rules forbid double quotes in paths, so wrapping the Start-Process ArgumentList in
   * literal double quotes safely handles paths with spaces.
   *
   * The node and entry point paths are also written as comment metadata near the top of the file, so that stale-path detection can recover them without having to
   * parse the Start-Process invocation.
   * @param definition - The service definition to serialize.
   * @returns The launcher content as a UTF-8 string with a leading BOM.
   */
  function generateLauncher(definition: ServiceDefinition): string {

    const stdoutLog = path.join(definition.logsDir, "service-stdout.log");
    const stderrLog = path.join(definition.logsDir, "service-stderr.log");

    // The Start-Process ArgumentList is a PowerShell single-quoted string that contains a literal double-quoted entry-point path. Windows disallows double quotes
    // in paths, so this quoting is always well-formed.
    const argumentList = powerShellLiteral("\"" + definition.entryPoint + "\"");

    // PowerShell 5.1's default file encoding is ambiguous. A leading UTF-8 BOM (U+FEFF) ensures every supported PowerShell version parses the launcher as UTF-8.
    // Windows line endings (CRLF) are conventional for .ps1 files and match what tools like Set-Content produce.
    return "\uFEFF" + [
      "# PrismCast service launcher.",
      "#",
      "# This file is auto-generated by `prismcast service install`. A start or restart that updates its paths keeps the environment variables below and rewrites",
      "# the rest, and `prismcast service install --force` rewrites all of it from the environment of the shell that runs it.",
      "#",
      "# The following metadata lines are read back by `prismcast service` commands to find the running server and to detect stale paths after a PrismCast",
      "# upgrade. Do not remove them.",
      "# node: " + definition.nodePath,
      "# entry: " + definition.entryPoint,
      "",
      "# Environment variables for the service process.",
      ...launcherEnvironmentLines(definition.envVars),
      "",
      "# Spawn node with stdout and stderr redirected to separate log files. Start-Process binds the child's file descriptors directly, so byte-level content flows",
      "# through unmodified. WindowStyle 'Hidden' gives node its own hidden console - the reliable pattern for combining stream redirection with a suppressed window",
      "# across every supported PowerShell version. Since the outer PowerShell is already launched hidden by Task Scheduler, the user sees no window at any point.",
      "# -Wait keeps the PowerShell host alive until node exits, so Task Scheduler's RestartOnFailure policy can observe non-zero exit codes and restart as intended.",
      "$startArgs = @{",
      "  ArgumentList = " + argumentList,
      "  FilePath = " + powerShellLiteral(definition.nodePath),
      "  PassThru = $true",
      "  RedirectStandardError = " + powerShellLiteral(stderrLog),
      "  RedirectStandardOutput = " + powerShellLiteral(stdoutLog),
      "  Wait = $true",
      "  WindowStyle = 'Hidden'",
      "  WorkingDirectory = " + powerShellLiteral(definition.workingDir),
      "}",
      "",
      "$process = Start-Process @startArgs",
      "exit $process.ExitCode",
      ""
    ].join("\r\n");
  }

  /**
   * Removes legacy service artifacts (.cmd launcher, .vbs wrapper, .xml task definition, and the service-installed.marker file) from prior PrismCast versions.
   * Safe to call unconditionally; missing files are silently ignored.
   * @param installDir - The service file directory.
   */
  async function removeLegacyWindowsArtifacts(installDir: string): Promise<void> {

    const legacyFiles = [
      path.join(installDir, "prismcast-service.cmd"),
      path.join(installDir, "prismcast-service.vbs"),
      path.join(installDir, "prismcast-task.xml"),
      path.join(installDir, "service-installed.marker")
    ];

    await Promise.all(legacyFiles.map(async (filePath) => io.rm(filePath, { force: true })));
  }

  /**
   * Reads the running service's processes into the literals a script that stops the task takes after its other parameters: the server's PID, then the
   * launcher's, each empty when no running launcher with its node was found, so the script runs the task stop alone.
   * @returns The server's and the launcher's PIDs as strings, in the scripts' parameter order.
   */
  function serviceProcessLiterals(): [string, string] {

    const processes = findWindowsServiceProcesses(io);

    return [ String(processes?.serverPid ?? ""), String(processes?.launcherPid ?? "") ];
  }

  return {

    async install(definition: ServiceDefinition): Promise<void> {

      const launcherPath = io.getServiceFilePath();
      const installDir = io.getServiceFileDirectory();

      // Ensure directories exist.
      await io.mkdir(installDir, { recursive: true });
      await io.mkdir(definition.logsDir, { recursive: true });

      // Remove legacy artifacts from pre-PowerShell versions so the data directory contains only the current launcher.
      await removeLegacyWindowsArtifacts(installDir);

      // The running node is found by the entry point the installed launcher records, so its processes are read before the new launcher replaces that record
      // with an entry point a reinstall may have changed.
      const processLiterals = serviceProcessLiterals();

      // Write the launcher .ps1 with a UTF-8 BOM for unambiguous PowerShell parsing across versions.
      await io.writeFile(launcherPath, generateLauncher(definition));

      // Register (or replace) the scheduled task. -Force in the registration script handles reinstall.
      await invokePowerShell(WINDOWS_REGISTER_SCRIPT, [ taskName, launcherPath, ...processLiterals ]);

      // Start the task immediately so the user does not need to log out and back in.
      try {

        await invokePowerShell(WINDOWS_START_SCRIPT, [taskName]);
      } catch {

        // Best-effort start. The task is registered and will fire at next logon regardless.
      }
    },

    async isInstalled(): Promise<boolean> {

      try {

        await invokePowerShell(WINDOWS_IS_INSTALLED_SCRIPT, [taskName]);

        return true;
      } catch {

        return false;
      }
    },

    async isRunning(): Promise<boolean> {

      try {

        await invokePowerShell(WINDOWS_IS_RUNNING_SCRIPT, [taskName]);

        return true;
      } catch {

        return false;
      }
    },

    platform: "windows",

    serviceManager: "windows-scheduler",

    async start(): Promise<void> {

      await invokePowerShell(WINDOWS_START_SCRIPT, [taskName]);
    },

    async stop(): Promise<void> {

      await invokePowerShell(WINDOWS_STOP_SCRIPT, [ taskName, ...serviceProcessLiterals() ]);
    },

    async uninstall(): Promise<void> {

      const launcherPath = io.getServiceFilePath();
      const installDir = io.getServiceFileDirectory();

      // Stop the service, then deregister the task. SilentlyContinue in the script makes each step a no-op if the task was never registered.
      try {

        await invokePowerShell(WINDOWS_UNREGISTER_SCRIPT, [ taskName, ...serviceProcessLiterals() ]);
      } catch {

        // Ignore - task may not exist.
      }

      // Remove the launcher and any residual legacy artifacts.
      await io.rm(launcherPath, { force: true });
      await removeLegacyWindowsArtifacts(installDir);
    }
  };
}

/**
 * Paths extracted from an existing service file.
 */
export interface ServicePaths {

  // The entry point path (e.g., /opt/homebrew/lib/node_modules/prismcast/dist/index.js).
  entryPoint: string;

  // The node binary path (e.g., /opt/homebrew/bin/node).
  nodePath: string;
}

/**
 * An installed service as its service file records it: the node binary and entry point it runs and every environment variable it sets.
 */
export interface InstalledService extends ServicePaths {

  // Every environment variable the service file sets, its PRISMCAST_SERVICE marker among them, or an empty record when it sets none.
  readonly envVars: Readonly<Record<string, string>>;
}

/**
 * Result of stale path detection.
 */
export interface StalePathResult {

  // The entry point from the service file (present when stale).
  entryPoint?: string;

  // The node binary from the service file (present when stale).
  nodePath?: string;

  // True if one or more paths in the service file no longer exist on disk.
  stale: boolean;
}

/**
 * The processes a running Windows service task holds, read from one process-table snapshot.
 */
export interface ServiceProcesses {

  // The PID of the PowerShell launcher Task Scheduler started for the task, which stays alive until node and its descendants have exited.
  readonly launcherPid: number;

  // The PID of the node process the launcher started: the PrismCast server a stop asks to shut down.
  readonly serverPid: number;
}

/**
 * Reads the existing service file once into the node binary and PrismCast entry point it runs and every environment variable it sets. Each platform has its own
 * format: the launchd plist's ProgramArguments array and EnvironmentVariables dict, the systemd unit's ExecStart and Environment= lines, or the Windows
 * PowerShell launcher's comment metadata and $env: assignments. Each environment reader is the exact inverse of the writer beside it, so a rebuild from this
 * record carries every saved variable unchanged.
 * @param io - The generator I/O context. Defaults to createDefaultGeneratorIO() which wires real runtime I/O.
 * @returns The installed service, or null if the file does not exist, cannot be read, or holds no readable paths.
 */
export function readInstalledService(io: GeneratorIO = createDefaultGeneratorIO()): Nullable<InstalledService> {

  const filePath = io.getServiceFilePath();

  if(!io.existsSync(filePath)) {

    return null;
  }

  let content: string;

  try {

    content = io.readFileSync(filePath);
  } catch {

    return null;
  }

  switch(io.getPlatform()) {

    // Launchd plist: the ProgramArguments array contains two <string> elements - the first is the node path, the second is the entry point. We slice to the section
    // after the ProgramArguments key, then take the first two string values via matchAll + iterator helpers (lazy, early-terminating, no intermediate arrays).
    // The plist writer XML-escapes every value, so each path is decoded as the environment's values are.
    case "darwin": {

      const programArgsIndex = content.indexOf("<key>ProgramArguments</key>");

      if(programArgsIndex === -1) {

        return null;
      }

      const [ nodePath, entryPoint ] = content.slice(programArgsIndex)
        .matchAll(/<string>([^<]+)<\/string>/g)
        .take(2)
        .map((match) => match[1])
        .toArray();

      if(!nodePath || !entryPoint) {

        return null;
      }

      return { entryPoint: unescapeXml(entryPoint), envVars: readPlistEnvironment(content), nodePath: unescapeXml(nodePath) };
    }

    // Systemd unit: ExecStart=<node> <entrypoint> on one line. parseExecStartFields owns the field grammar and answers null for anything it cannot read as
    // exactly two paths.
    case "linux": {

      const execStart = /^ExecStart=(.+)$/m.exec(content)?.[1];

      if(!execStart) {

        return null;
      }

      const paths = parseExecStartFields(execStart);

      if(!paths) {

        return null;
      }

      return { ...paths, envVars: readUnitEnvironment(content) };
    }

    // Windows: paths are stored as "# node: <path>" and "# entry: <path>" metadata comments near the top of the PowerShell launcher. The .trim() strips the
    // leading space that follows the colon in that format.
    case "windows": {

      const nodePath = /^# node:(.+)$/m.exec(content)?.[1]?.trim();
      const entryPoint = /^# entry:(.+)$/m.exec(content)?.[1]?.trim();

      if(!nodePath || !entryPoint) {

        return null;
      }

      return { entryPoint, envVars: readLauncherEnvironment(content), nodePath };
    }

    default: {

      return null;
    }
  }
}

/**
 * Finds the PrismCast server a running Windows service task holds, and the launcher that started it, in one process-table snapshot. A launcher is any process
 * whose command line names the service file, and the server is its child whose command line names the entry point the launcher's metadata records. The child
 * is matched by that entry point rather than taken as the launcher's only child, because the launcher's other child is its console host. Every launcher
 * candidate is tried in table order, because a process holding the launcher file open, an editor among them, names its path too. Each path is compared
 * without regard to case, as Windows compares paths.
 * @param io - The generator I/O context. Defaults to createDefaultGeneratorIO() which wires real runtime I/O.
 * @returns The launcher's and the server's PIDs, or null when the service file cannot be read or no launcher in the table has the server as its child.
 */
export function findWindowsServiceProcesses(io: GeneratorIO = createDefaultGeneratorIO()): Nullable<ServiceProcesses> {

  const installed = readInstalledService(io);

  if(!installed) {

    return null;
  }

  const launcherPath = io.getServiceFilePath().toLowerCase();
  const entryPoint = installed.entryPoint.toLowerCase();
  const processes = io.listProcesses();

  for(const launcher of processes) {

    if(!launcher.commandLine.toLowerCase().includes(launcherPath)) {

      continue;
    }

    const server = processes.find((candidate) => (candidate.ppid === launcher.pid) && candidate.commandLine.toLowerCase().includes(entryPoint));

    if(server) {

      return { launcherPid: launcher.pid, serverPid: server.pid };
    }
  }

  return null;
}

/**
 * Checks whether the paths in the existing service file still exist on disk. This detects the common post-upgrade scenario where Homebrew or npm has moved the
 * installation to a new versioned directory and the old paths no longer resolve.
 * @param io - The generator I/O context. Defaults to createDefaultGeneratorIO() which wires real runtime I/O.
 * @returns A StalePathResult indicating which paths are missing, or null if the service file does not exist or cannot be parsed.
 */
export function detectStalePaths(io: GeneratorIO = createDefaultGeneratorIO()): Nullable<StalePathResult> {

  const installed = readInstalledService(io);

  if(!installed) {

    return null;
  }

  const nodeStale = !io.existsSync(installed.nodePath);
  const entryStale = !io.existsSync(installed.entryPoint);

  return {

    entryPoint: entryStale ? installed.entryPoint : undefined,
    nodePath: nodeStale ? installed.nodePath : undefined,
    stale: nodeStale || entryStale
  };
}

/**
 * Returns the service generator for the current platform.
 * @param io - The generator I/O context. Defaults to createDefaultGeneratorIO() which wires real runtime I/O.
 * @returns The appropriate ServiceGenerator, or null if the platform is not supported.
 */
export function getServiceGenerator(io: GeneratorIO = createDefaultGeneratorIO()): Nullable<ServiceGenerator> {

  switch(io.getPlatform()) {

    case "darwin": {

      return createLaunchdGenerator(io);
    }

    case "linux": {

      return createSystemdGenerator(io);
    }

    case "windows": {

      return createWindowsSchedulerGenerator(io);
    }

    default: {

      return null;
    }
  }
}

/**
 * Returns the full set of env var names that represent user-configurable PrismCast settings. Derived from CONFIG_METADATA (the documented single source of truth
 * for configurable settings) plus the bootstrap variables config/paths.ts reads before config.json is, which have no metadata entry. Deriving from those owners
 * means a setting is captured by the service layer the moment its owner declares it - no second list to maintain.
 * @returns An array of env var names.
 */
function getConfigurableEnvVarNames(): string[] {

  const fromMetadata = Object.values(CONFIG_METADATA).flat().map((setting) => setting.envVar).filter((envVar) => envVar !== null);

  return [ ...fromMetadata, ...BOOTSTRAP_ENV_VARS.map((variable) => variable.name) ];
}

/**
 * Collects environment variables that should be persisted in the service definition. Captures every CONFIG_METADATA-declared env var (plus the bootstrap
 * variables that cannot live there) that is currently set in process.env, so anything the user configured via env for this run is preserved into the installed
 * service.
 * @returns A record of environment variable names to values.
 */
export function collectServiceEnvironment(): Record<string, string> {

  const envVars: Record<string, string> = {};

  // Always capture PATH so that FFmpeg and other tools can be found. Service managers like launchd use a minimal PATH by default (/usr/bin:/bin:/usr/sbin:/sbin)
  // which does not include Homebrew or other common tool locations.
  const pathEnv = process.env["PATH"];

  if(pathEnv) {

    envVars["PATH"] = pathEnv;
  }

  for(const key of getConfigurableEnvVarNames()) {

    const value = process.env[key];

    if(value !== undefined) {

      envVars[key] = value;
    }
  }

  return envVars;
}

/**
 * Builds a ServiceDefinition from the current runtime paths and a service environment. Composes the platform helpers (node path, entry point, working directory)
 * with the environment, places the logs in the data directory that environment names, and stamps PRISMCAST_SERVICE=1 over it for service-mode detection. An
 * install passes no environment and takes the shell's; a rebuild after a path change passes the environment the installed service file saved.
 * @param envVars - The service's environment. Defaults to collectServiceEnvironment(), the shell's.
 * @returns The structured service definition.
 */
export function buildServiceDefinition(envVars: Readonly<Record<string, string>> = collectServiceEnvironment()): ServiceDefinition {

  return {

    entryPoint: getPrismCastEntryPoint(),
    envVars: { ...envVars, PRISMCAST_SERVICE: "1" },
    logsDir: resolveDataDir(envVars),
    nodePath: getNodeExecutablePath(),
    workingDir: getPrismCastWorkingDirectory()
  };
}
