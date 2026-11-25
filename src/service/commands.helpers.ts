/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * commands.helpers.ts: Shared test helpers for the service command suite. Hosts the FakeGenerator fixture (ServiceGenerator double that records every method
 * invocation), the makeFakeGenerator factory, the ContextHarness shape (captured stdout/stderr arrays, the environment each service-definition build was
 * given, and the synthetic ServiceContext), and the makeContextHarness factory. The literal-context handler tests (commands.install.test.ts,
 * commands.lifecycle.test.ts, commands.status.test.ts) consume these; commands.test.ts uses its own local platform and HOME stubbing instead.
 */

import type { InstalledService, ServiceDefinition, ServiceGenerator, StalePathResult } from "./generators.ts";
import type { ServiceContext, StreamsResponse } from "./commands.ts";
import type { Nullable } from "../types/index.ts";

export interface FakeGenerator extends ServiceGenerator {

  installed: boolean;
  installs: ServiceDefinition[];
  installShouldThrow: Nullable<Error>;
  isInstalledCalls: number;
  isRunningCalls: number;
  running: boolean;
  startCalls: number;
  startShouldThrow: Nullable<Error>;
  stopCalls: number;
  stopShouldThrow: Nullable<Error>;
  uninstallCalls: number;
  uninstallShouldThrow: Nullable<Error>;
}

/* Builds a FakeGenerator: a ServiceGenerator double whose install/start/stop/uninstall methods record every invocation (via the *Calls counters and the
 * installs array) and mutate installed/running state to reflect a real service manager's lifecycle. Each *ShouldThrow override lets a test force the
 * corresponding method to reject with the given error on its next call, exercising the caller's error-handling path. Any FakeGenerator field can be
 * overridden directly through the overrides argument, including installed/running to seed a starting state.
 */
export function makeFakeGenerator(overrides: Partial<FakeGenerator> = {}): FakeGenerator {

  const generator: FakeGenerator = {

    install: async (definition: ServiceDefinition): Promise<void> => {

      generator.installs.push(definition);

      if(generator.installShouldThrow) {

        throw generator.installShouldThrow;
      }

      generator.installed = true;
      generator.running = true;
    },
    installShouldThrow: null,
    installed: false,
    installs: [],
    isInstalled: async (): Promise<boolean> => {

      generator.isInstalledCalls++;

      return generator.installed;
    },
    isInstalledCalls: 0,
    isRunning: async (): Promise<boolean> => {

      generator.isRunningCalls++;

      return generator.running;
    },
    isRunningCalls: 0,
    platform: "darwin",
    running: false,
    serviceManager: "launchd",
    start: async (): Promise<void> => {

      generator.startCalls++;

      if(generator.startShouldThrow) {

        throw generator.startShouldThrow;
      }

      generator.running = true;
    },
    startCalls: 0,
    startShouldThrow: null,
    stop: async (): Promise<void> => {

      generator.stopCalls++;

      if(generator.stopShouldThrow) {

        throw generator.stopShouldThrow;
      }

      generator.running = false;
    },
    stopCalls: 0,
    stopShouldThrow: null,
    uninstall: async (): Promise<void> => {

      generator.uninstallCalls++;

      if(generator.uninstallShouldThrow) {

        throw generator.uninstallShouldThrow;
      }

      generator.installed = false;
      generator.running = false;
    },
    uninstallCalls: 0,
    uninstallShouldThrow: null,
    ...overrides
  };

  return generator;
}

export interface ContextHarness {

  context: ServiceContext;

  // The environment each buildServiceDefinition call was given, in call order, undefined for a call that passed none.
  definitionEnvVars: (Readonly<Record<string, string>> | undefined)[];
  generator: FakeGenerator | null;
  stderr: string[];
  stdout: string[];
}

export interface ContextOverrides {

  detectStalePaths?: () => Nullable<StalePathResult>;
  fetchActiveStreams?: (port: number) => Promise<Nullable<StreamsResponse>>;

  /* Three states are distinguished here: omitted (undefined) seeds the harness with a fresh default FakeGenerator, an explicit FakeGenerator is used as
   * given, and an explicit null simulates a platform with no available service manager (getGenerator() then returns null, as the real ServiceContext does
   * on an unsupported platform).
   */
  generator?: FakeGenerator | null;
  getServerPort?: () => Promise<number>;
  platform?: string;
  readInstalledService?: () => Nullable<InstalledService>;
}

/* Builds a ContextHarness: a synthetic ServiceContext backed by literal values and stdout/stderr capture arrays, plus the FakeGenerator instance the
 * context's getGenerator() resolves to (or null - see the ContextOverrides.generator states above). Every ContextOverrides field lets a test replace the
 * corresponding ServiceContext method or value; anything left unspecified falls back to a fixed darwin-flavored default (paths under /Users/test, port
 * 5589, launchd). The returned stdout/stderr arrays accumulate every line the handler under test writes, and definitionEnvVars every environment the
 * context's buildServiceDefinition() was given, for assertion after the call.
 */
export function makeContextHarness(overrides: ContextOverrides = {}): ContextHarness {

  const stdout: string[] = [];
  const stderr: string[] = [];
  const definitionEnvVars: (Readonly<Record<string, string>> | undefined)[] = [];

  // See the ContextOverrides.generator comment above for the three states this ternary distinguishes.
  const generator = overrides.generator === null ? null : (overrides.generator ?? makeFakeGenerator());

  const definition: ServiceDefinition = {

    entryPoint: "/usr/local/lib/prismcast/dist/index.js",
    envVars: {},
    logsDir: "/Users/test/.prismcast",
    nodePath: "/usr/local/bin/node",
    workingDir: "/Users/test/.prismcast"
  };

  const context: ServiceContext = {

    buildServiceDefinition: (envVars?: Readonly<Record<string, string>>): ServiceDefinition => {

      definitionEnvVars.push(envVars);

      return definition;
    },
    detectStalePaths: overrides.detectStalePaths ?? ((): Nullable<StalePathResult> => null),
    fetchActiveStreams: overrides.fetchActiveStreams ?? (async (): Promise<Nullable<StreamsResponse>> => null),
    getDataDir: (): string => "/Users/test/.prismcast",
    getEntryPoint: (): string => "/usr/local/lib/prismcast/dist/index.js",
    getGenerator: (): Nullable<ServiceGenerator> => generator,
    getNodePath: (): string => "/usr/local/bin/node",

    // The cast widens the plain-string ContextOverrides.platform to ServiceContext's return type so tests can pass values (e.g. an unsupported platform
    // name) that fall outside the real Platform union, exercising branches the real getPlatform() could never trigger.
    getPlatform: () => (overrides.platform ?? "darwin") as ReturnType<ServiceContext["getPlatform"]>,
    getServerPort: overrides.getServerPort ?? (async (): Promise<number> => 5589),
    getServiceFilePath: (): string => "/Users/test/Library/LaunchAgents/com.prismcast.plist",
    readInstalledService: overrides.readInstalledService ?? ((): Nullable<InstalledService> => null),
    stderr: (line: string): void => { stderr.push(line); },
    stdout: (line: string): void => { stdout.push(line); }
  };

  return { context, definitionEnvVars, generator, stderr, stdout };
}
