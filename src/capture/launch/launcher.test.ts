/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * launcher.test.ts: Unit tests for the capture launcher and the extension handle it answers. The launch runs against a launch port and a browser double, while
 * the server it starts is the real one on the loopback address, so the handshake's hello travels over a real control connection that the worker double opens
 * the way the offscreen document does.
 *
 * The browser double's target waits are the testing layer's target-wait double, which bounds a wait the way Puppeteer's does: a timeout of 0 arms no timer, a
 * positive timeout arms one, and a wait handed none arms Puppeteer's default. Everything else is built in this file. The browser double records every install,
 * listing and uninstall in one ordered log, so a row reads the launch's install, uninstall and second install in the order they ran, answers each install and
 * the uninstall with what the row injects, answers the target waits from the fake service-worker targets the row injects, counting each wait that finds none
 * and holds and waking a held wait on a target the row announces, lists the same targets to a lookup that reads them without waiting, and disconnects on
 * demand; the worker double answers the handshake's connect by dialing the server's control connection and saying hello with a token the row chooses, or with
 * the row's own answer for a worker Chrome stops mid-connect, and reports when that connection closes. Every row ends with its browser disconnected or its
 * launch rejected, which closes its server, so the file holds nothing open once its last row settles.
 */

import type { Browser, Extension, LaunchOptions, Target, WebWorker } from "puppeteer-core";
import { CAPTURE_EXTENSION_ABSENT_MESSAGE, CAPTURE_EXTENSION_GONE_MESSAGE, CAPTURE_WORKER_ABSENT_MESSAGE, getCaptureExtension,
  launchWithCaptureExtension } from "./launcher.ts";
import { CAPTURE_EXTENSION_DIRECTORY, CAPTURE_EXTENSION_ID, CAPTURE_WORKER_URL } from "./extension.ts";
import { EventEmitter, once } from "node:events";
import { PUPPETEER_TARGET_WAIT_TIMEOUT_MS, makeTargetWait } from "../../testing.helpers.ts";
import { describe, test } from "node:test";
import type { HostAddress } from "../protocol.ts";
import { WebSocket } from "ws";
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { setImmediate as immediate } from "node:timers/promises";
import { promisify } from "node:util";

// What Chrome answers an install with, as much of it as the launcher reads: the installed extension, carrying its id.
type InstalledExtension = Pick<Extension, "id">;

// One call the launcher made on the browser double, with its argument.
type BrowserCall = { readonly method: "extensions" } | { readonly id: string; readonly method: "uninstallExtension" } |
  { readonly method: "installExtension"; readonly path: string };

// The calls a launch makes on the browser, in order: the extension installed from its directory, uninstalled by its id, and installed again.
const LAUNCH_CALLS: readonly BrowserCall[] = [

  { method: "installExtension", path: CAPTURE_EXTENSION_DIRECTORY },
  { id: CAPTURE_EXTENSION_ID, method: "uninstallExtension" },
  { method: "installExtension", path: CAPTURE_EXTENSION_DIRECTORY }
];

// Another extension's worker, which the handle must never take for this extension's, wherever the browser lists it.
const OTHER_WORKER_URL = "chrome-extension://abcdefghijklmnopabcdefghijklmnop/worker.js";

// The signal a row hands an evaluate whose bound is not what the row reads. Nothing aborts it.
const NEVER_ABORTS = new AbortController().signal;

// A worker double and what it was asked to do.
interface WorkerDouble {

  connects: HostAddress[];

  // Settles once the control connection the double dialed has closed, whichever side closed it.
  controlClosed: Promise<void>;
  evaluations: string[];
  worker: WebWorker;
}

// A row's own answer to an evaluation, handed the double it runs in.
type WorkerAnswer = (double: WorkerDouble) => Promise<unknown>;

// The browser double and the record of everything the launcher did to it.
interface BrowserDouble {

  browser: Browser;

  // Every install, listing and uninstall the launcher made, in the order it made them.
  calls: BrowserCall[];

  // Announces a target the way Chrome's target event does, so a held wait whose predicate matches it ends with it.
  createTarget: (target: Target) => void;
  disconnect: () => void;

  // Settles when a target wait first holds, so a row can act while a lookup is waiting.
  firstHeld: Promise<void>;

  // The target waits that found no matching target and held until an announced target matched, their signal aborted or their timeout passed.
  heldWaits: number;
}

/**
 * Builds a worker double. A connect dials the host's control connection and says hello with the token the row chose, the way the offscreen document does,
 * unless the row gives the connect an answer of its own; every other evaluation runs the row's own answer.
 * @param options - The worker's behavior.
 * @param options.answer - What an evaluation other than the connect does. Resolves with "answered" by default.
 * @param options.connect - What a connect does in place of dialing the host, recorded among the connects all the same. Dials by default.
 * @param options.helloToken - The token the hello carries. Defaults to the token the connect was handed.
 * @returns The double.
 */
function makeWorker(options: { answer?: WorkerAnswer; connect?: WorkerAnswer; helloToken?: string } = {}): WorkerDouble {

  // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
  const controlClosed = Promise.withResolvers<void>();
  const double: WorkerDouble = { connects: [], controlClosed: controlClosed.promise, evaluations: [], worker: null as unknown as WebWorker };
  const client = { detached: false };

  double.worker = {

    client,
    evaluate: async (func: unknown, ...args: unknown[]): Promise<unknown> => {

      const source = String(func);

      double.evaluations.push(source);

      if(source.includes("connectHost")) {

        const host = args[0] as HostAddress;

        double.connects.push(host);

        if(options.connect) {

          return options.connect(double);
        }

        const control = new WebSocket("ws://127.0.0.1:" + String(host.port) + "/");

        control.on("open", () => { control.send(JSON.stringify({ token: options.helloToken ?? host.token, type: "hello" })); });
        control.on("close", () => { controlClosed.resolve(); });
        control.on("error", () => { /* The server closing the connection at the row's end is expected. */ });

        return undefined;
      }

      return (options.answer ?? (async (): Promise<unknown> => "answered"))(double);
    }
  } as unknown as WebWorker;

  return double;
}

/**
 * Builds a fake service-worker target for a URL, answering the given worker.
 * @param url - The target's URL.
 * @param worker - The worker the target answers.
 * @returns The target.
 */
function makeTarget(url: string, worker: WorkerDouble): Target {

  return { type: (): string => "service_worker", url: (): string => url, worker: async (): Promise<WebWorker> => worker.worker } as unknown as Target;
}

/**
 * Builds the browser double.
 * @param options - Chrome's answers.
 * @param options.install - What Chrome answers the install at each position in the launch, counted from 0. Answers an extension carrying this extension's id
 *   by default.
 * @param options.targets - The service-worker targets a wait can find and a listing reports. Read afresh on every wait and every listing, so a row can change
 *   what a later lookup finds.
 * @param options.uninstall - What Chrome answers the uninstall. Resolves by default.
 * @returns The double.
 */
function makeBrowser(options: { install?: (position: number) => Promise<InstalledExtension>; targets: () => Target[];
  uninstall?: () => Promise<void>; }): BrowserDouble {

  const emitter = new EventEmitter();
  // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
  const firstHeld = Promise.withResolvers<void>();

  let connected = true;
  let installs = 0;

  const double: BrowserDouble = {

    browser: {

      get connected(): boolean {

        return connected;
      },
      extensions: async (): Promise<Map<string, unknown>> => {

        double.calls.push({ method: "extensions" });

        return new Map();
      },
      installExtension: async (path: string): Promise<InstalledExtension> => {

        double.calls.push({ method: "installExtension", path });

        return (options.install ?? (async (): Promise<InstalledExtension> => ({ id: CAPTURE_EXTENSION_ID })))(installs++);
      },
      once: (event: string, listener: () => void): unknown => emitter.once(event, listener),
      targets: (): Target[] => options.targets(),
      uninstallExtension: async (id: string): Promise<void> => {

        double.calls.push({ id, method: "uninstallExtension" });

        await options.uninstall?.();
      },

      // The wait reads the targets a listing reports and the target events the row announces, and each wait that holds is counted and settles firstHeld.
      waitForTarget: makeTargetWait({

        emitter,
        event: "targetcreated",
        onHeld: (): void => {

          double.heldWaits++;
          firstHeld.resolve();
        },
        targets: options.targets
      })
    } as unknown as Browser,
    calls: [],
    createTarget: (target: Target): void => { emitter.emit("targetcreated", target); },
    disconnect: (): void => {

      connected = false;
      emitter.emit("disconnected");
    },
    firstHeld: firstHeld.promise,
    heldWaits: 0
  };

  return double;
}

// The bound on a child that runs one launch and does nothing else. It is many times what the launch takes, so a child still running at the bound is held by a
// server its launch left listening, and it sits under the runner's per-test timeout so the row reports the hold itself.
const ALONE_BOUND_MS = 10000;

const execFileAsync = promisify(execFile);

/**
 * Runs a script in a child process that imports the launcher and does nothing else, and reports how the child ended. A server the launch left listening holds
 * the child open, which is what makes this the reading of a close that the process's own resource list cannot give: that list keeps a closed server's handle.
 * @param script - The script, which reads the launcher as launchWithCaptureExtension.
 * @returns "exited" when the child exited on its own with status 0, "held" when the bound ended it, and the failure otherwise.
 */
async function runAlone(script: string): Promise<string> {

  // The child runs as a plain process rather than as one of the runner's test processes, so the runner's marker for those is not passed on.
  const env = { ...process.env };

  delete env["NODE_TEST_CONTEXT"];

  const source = "import { launchWithCaptureExtension } from " + JSON.stringify(new URL("./launcher.ts", import.meta.url).href) + ";\n" + script;

  try {

    await execFileAsync(process.execPath, [ "--input-type=module", "--eval", source ], { env, timeout: ALONE_BOUND_MS });

    return "exited";
  } catch(error) {

    return ((error as { killed?: boolean }).killed === true) ? "held" : ("failed: " + String(error));
  }
}

/**
 * Reports whether a port refuses a connection, which is a server's close read from the outside.
 * @param port - The port.
 * @returns True when nothing listens there.
 */
async function refuses(port: number): Promise<boolean> {

  const client = new WebSocket("ws://127.0.0.1:" + String(port) + "/");
  const [failure] = await once(client, "error") as [Error];

  return failure.message.includes("ECONNREFUSED");
}

describe("launchWithCaptureExtension", () => {

  test("launches through the port with the extension's needs added to the caller's options, then installs, uninstalls and installs the extension again", async () => {

    const worker = makeWorker();
    const double = makeBrowser({ targets: () => [makeTarget(CAPTURE_WORKER_URL, worker)] });
    const launched: LaunchOptions[] = [];

    const capture = await launchWithCaptureExtension(async (options: LaunchOptions): Promise<Browser> => {

      launched.push(options);

      return double.browser;
    }, { args: ["--caller-flag"], headless: false });

    try {

      assert.equal(launched.length, 1, "Chrome is launched once, through the port");
      assert.deepEqual(launched[0], { args: [ "--caller-flag", "--allowlisted-extension-id=" + CAPTURE_EXTENSION_ID ], enableExtensions: true, headless: false,
        pipe: true }, "the caller's options are kept and the extension's needs added to them");
      assert.deepEqual(double.calls, LAUNCH_CALLS,
        "the extension is installed from its own directory, uninstalled and installed again, in that order, and nothing else is asked of the browser");
      assert.equal(capture.browser, double.browser, "the launch answers the browser the port started");
      assert.equal(capture.extension.id, CAPTURE_EXTENSION_ID, "with the extension that installed as itself");
    } finally {

      double.disconnect();
      await capture.server.close();
    }
  });

  test("closes the server it started when the launch rejects, and passes the rejection on unchanged", async () => {

    const refusal = new Error("Chrome did not start.");

    await assert.rejects(launchWithCaptureExtension(async (): Promise<Browser> => { throw refusal; }, {}), (error: unknown) => error === refusal,
      "the launch's own rejection is what the caller sees");

    assert.equal(await runAlone("await launchWithCaptureExtension(async () => { throw new Error(\"Chrome did not start.\"); }, {}).catch(() => null);"),
      "exited", "a process whose launch rejected holds no server open");
  });

  test("refuses an install Chrome answers with another id, closing its server", async () => {

    // An install answered with another id is a manifest key Chrome ignored, and every later lookup by this extension's id would wait for a worker that never comes.
    const foreignId = "abcdefghijklmnopabcdefghijklmnop";
    const double = makeBrowser({ install: async (): Promise<InstalledExtension> => ({ id: foreignId }), targets: () => [] });

    await assert.rejects(launchWithCaptureExtension(async (): Promise<Browser> => double.browser, {}), (error: unknown) => {

      assert.ok(error instanceof Error);
      assert.ok(error.message.includes("capture extension"));
      assert.ok(error.message.includes(foreignId));

      return true;
    }, "the refusal names the id Chrome answered and carries the capture-extension phrase the classifier reads");

    double.disconnect();

    const script = "const browser = { connected: true, installExtension: async () => ({ id: " + JSON.stringify(foreignId) +
      " }), once: () => browser };\nawait launchWithCaptureExtension(async () => browser, {}).catch(() => null);";

    assert.equal(await runAlone(script), "exited", "a process whose install was refused holds no server open");
  });

  test("closes its server when the uninstall rejects, and passes the rejection on unchanged without installing again", async () => {

    /* The uninstall is what drops the worker script Chrome cached for the extension's registration, so a second install after an uninstall that rejected could
     * run that cached script, and the launch ends at the rejection the way a failed install ends it: the uninstall's own error passed on and the server closed.
     * The call log shows the launch stopped where the rejection arose, and the child process reads the close from outside, as the second-install row does. The
     * browser disconnects in a finally, so a launch that resolved in spite of the rejection still closes its server and the row reports that failure rather than
     * holding the file open.
     */
    const refusal = new Error("Chrome did not uninstall the extension.");
    const double = makeBrowser({ targets: () => [], uninstall: async (): Promise<void> => { throw refusal; } });

    try {

      await assert.rejects(launchWithCaptureExtension(async (): Promise<Browser> => double.browser, {}), (error: unknown) => error === refusal,
        "the uninstall's own rejection is what the caller sees");
      assert.deepEqual(double.calls, LAUNCH_CALLS.slice(0, 2), "the first install and the uninstall ran, and nothing followed the uninstall that rejected");
    } finally {

      double.disconnect();
    }

    const script = "const browser = { connected: true, installExtension: async () => ({ id: " + JSON.stringify(CAPTURE_EXTENSION_ID) + " }), once: () => " +
      "browser, uninstallExtension: async () => { throw new Error(\"Chrome did not uninstall the extension.\"); } };\nawait launchWithCaptureExtension(async () " +
      "=> browser, {}).catch(() => null);";

    assert.equal(await runAlone(script), "exited", "a process whose uninstall rejected holds no server open");
  });

  test("closes its server when the second install rejects after the uninstall, and passes the rejection on unchanged", async () => {

    // The uninstall has dropped the profile's registration by the time the second install runs, so a launch that fails there leaves the profile registering no
    // capture extension until the next launch's first install registers it afresh.
    const refusal = new Error("Chrome did not install the extension.");
    const double = makeBrowser({

      install: async (position: number): Promise<InstalledExtension> => {

        if(position === 1) {

          throw refusal;
        }

        return { id: CAPTURE_EXTENSION_ID };
      },
      targets: () => []
    });

    await assert.rejects(launchWithCaptureExtension(async (): Promise<Browser> => double.browser, {}), (error: unknown) => error === refusal,
      "the second install's own rejection is what the caller sees");
    assert.deepEqual(double.calls, LAUNCH_CALLS, "the uninstall ran before the install that rejected, and that install was the launch's last call");

    double.disconnect();

    const script = "let installs = 0;\nconst browser = { connected: true, installExtension: async () => { installs++; if(installs === 2) { throw new Error(" +
      "\"Chrome did not install the extension.\"); } return { id: " + JSON.stringify(CAPTURE_EXTENSION_ID) + " }; }, once: () => browser, uninstallExtension: " +
      "async () => {} };\nawait launchWithCaptureExtension(async () => browser, {}).catch(() => null);";

    assert.equal(await runAlone(script), "exited", "a process whose second install rejected holds no server open");
  });

  test("closes its server and ends every wait when the browser disconnects", async () => {

    const double = makeBrowser({ targets: () => [] });
    const capture = await launchWithCaptureExtension(async (): Promise<Browser> => double.browser, {});
    const waiting = capture.extension.connected(new AbortController().signal);

    double.disconnect();

    await assert.rejects(waiting, { constructor: Error, message: CAPTURE_EXTENSION_GONE_MESSAGE }, "a handshake waiting on a browser that disconnected ends at once");

    // The control's closed settles once the server's own close has finished, so the port is free by the time it does.
    await capture.extension.closed;

    assert.equal(await refuses(capture.server.port), true, "the server closed with the browser");
  });
});

describe("the capture extension handle", () => {

  test("connects once the document's hello arrives with this launch's token, through the worker matched by its exact URL", async () => {

    // Another extension's worker comes first in the target list, which is where a match on any extension worker would bind the wrong one.
    const other = makeWorker({ answer: async (): Promise<unknown> => { throw new Error("The other extension's worker was evaluated."); } });
    const worker = makeWorker();
    const double = makeBrowser({ targets: () => [ makeTarget(OTHER_WORKER_URL, other), makeTarget(CAPTURE_WORKER_URL, worker) ] });
    const capture = await launchWithCaptureExtension(async (): Promise<Browser> => double.browser, {});

    try {

      await capture.extension.connected(new AbortController().signal);

      assert.deepEqual(worker.connects, [{ port: capture.server.port, token: capture.server.token }], "the worker was handed this launch's address and token");
      assert.deepEqual(other.evaluations, [], "the other extension's worker was never evaluated");
    } finally {

      double.disconnect();
    }
  });

  test("does not connect on a hello that carries another token, and lets the caller's signal end the wait", async () => {

    const worker = makeWorker({ helloToken: "another-launch" });
    const double = makeBrowser({ targets: () => [makeTarget(CAPTURE_WORKER_URL, worker)] });
    const capture = await launchWithCaptureExtension(async (): Promise<Browser> => double.browser, {});

    try {

      const deadline = new AbortController();
      const lapse = new Error("The handshake's deadline passed.");
      const waiting = capture.extension.connected(deadline.signal);

      /* The worker dials and says its hello, and the server reads the token and closes the connection. The deadline fires only once the worker has seen that
       * close, so the wait is still on because the hello was refused rather than because it had yet to arrive, and a server that took the hello would connect
       * the handshake first.
       */
      const first = await Promise.race([ worker.controlClosed.then(() => "refused"), waiting.then(() => "connected", () => "ended") ]);

      assert.equal(first, "refused", "the server closed the control connection whose hello carried another token while the handshake still waited");

      deadline.abort(lapse);

      await assert.rejects(waiting, (error: unknown) => error === lapse, "the caller's own reason ends the wait");
    } finally {

      double.disconnect();

      /* The refused connection's server side arms ws's 30-second close timer, which only that socket's close clears. The server's close resolves before that
       * socket's close event, which a later close phase of the event loop runs. After the server's close, the second immediate turn follows the close phase that
       * runs the socket's close, whichever phase the cleanup starts in, so that close and its clear land in this row, before a later row's mock timers replace
       * clearTimeout and leave the real timer holding the process open.
       */
      await capture.server.close();
      await immediate();
      await immediate();
    }
  });

  test("waits under the caller's signal alone for a worker that never appears, past Puppeteer's default timeout, and ends with the signal's reason", async (t) => {

    /* The launcher turns Puppeteer's own timeout off for the handshake's wait for its worker, so the deadline the caller hands the handshake is the one bound on
     * that wait. A wait left at Puppeteer's default would end the handshake of a worker slow to start at that default with the absent-worker message, ahead of a
     * deadline the caller set longer. So the row spends the default on the mock clock: the target-wait double arms its timer through the setTimeout it finds when
     * the wait holds, which the mock replaces for this row alone. The drain after the tick lets a rejection the timer caused travel the handshake's chain of
     * awaits before the row reads the wait, because a read taken in the tick's own turn would find the wait pending whether or not the timer had fired.
     */
    t.mock.timers.enable({ apis: ["setTimeout"] });

    const double = makeBrowser({ targets: () => [] });
    const capture = await launchWithCaptureExtension(async (): Promise<Browser> => double.browser, {});

    try {

      const deadline = new AbortController();
      const lapse = new Error("The handshake's deadline passed.");
      const waiting = capture.extension.connected(deadline.signal);

      let outcome = "pending";

      void waiting.then(() => { outcome = "connected"; }, () => { outcome = "ended"; });

      // A lookup that read the worker as absent would end the handshake before any wait held, and the race hands that rejection to the row.
      await Promise.race([ double.firstHeld, waiting ]);

      t.mock.timers.tick(PUPPETEER_TARGET_WAIT_TIMEOUT_MS + 1);
      await immediate();

      assert.equal(outcome, "pending", "the handshake still waits once Puppeteer's default timeout has passed");

      deadline.abort(lapse);

      await assert.rejects(waiting, (error: unknown) => error === lapse, "the caller's own reason ends the wait");
    } finally {

      double.disconnect();
    }
  });

  test("evaluates in the worker, and finds a worker Chrome restarted once, when the evaluation failed for its detached session alone", async () => {

    const second = makeWorker({ answer: async (): Promise<unknown> => "from the restarted worker" });

    let targets = [] as Target[];

    const first = makeWorker({

      answer: async (double: WorkerDouble): Promise<unknown> => {

        // Chrome stopped this worker mid-evaluation: its session detaches, and the target the next wait finds is the worker Chrome started again.
        (double.worker.client as unknown as { detached: boolean }).detached = true;
        targets = [makeTarget(CAPTURE_WORKER_URL, second)];

        throw new Error("Session closed. Most likely the worker has been closed.");
      }
    });

    targets = [makeTarget(CAPTURE_WORKER_URL, first)];

    const double = makeBrowser({ targets: () => targets });
    const capture = await launchWithCaptureExtension(async (): Promise<Browser> => double.browser, {});

    try {

      assert.equal(await capture.extension.evaluate(NEVER_ABORTS, () => "query"), "from the restarted worker",
        "the evaluation is answered by the worker found again");
      assert.equal(first.evaluations.length, 1, "the first worker was tried once");
      assert.equal(second.evaluations.length, 1, "and the restarted one once");
    } finally {

      double.disconnect();
    }
  });

  test("passes on a failure of the function itself, from a worker that is still attached, without looking again", async () => {

    const failure = new Error("chrome.tabs.get failed.");
    const worker = makeWorker({ answer: async (): Promise<unknown> => { throw failure; } });
    const double = makeBrowser({ targets: () => [makeTarget(CAPTURE_WORKER_URL, worker)] });
    const capture = await launchWithCaptureExtension(async (): Promise<Browser> => double.browser, {});

    try {

      await assert.rejects(capture.extension.evaluate(NEVER_ABORTS, () => "query"), (error: unknown) => error === failure,
        "the function's own failure travels unchanged");
      assert.equal(worker.evaluations.length, 1, "and the worker was asked once");
    } finally {

      double.disconnect();
    }
  });

  test("once the handshake has resolved, reports a worker that has gone at once and finds one Chrome started again, without waiting", async () => {

    /* A worker Chrome stopped returns on no event, so after the handshake a lookup that waited for its target would hold the caller until its own bound for a
     * worker that is not coming. The handshake's hello is what marks the change: the handshake finds the worker by waiting and holds it, and once its session
     * has detached each lookup reads the browser's targets once - nothing listed is reported at once with the worker-absent message, and a worker listed again is
     * found and evaluated.
     */
    const first = makeWorker();
    const restarted = makeWorker({ answer: async (): Promise<unknown> => "from the restarted worker" });

    let targets: Target[] = [makeTarget(CAPTURE_WORKER_URL, first)];

    const double = makeBrowser({ targets: () => targets });
    const capture = await launchWithCaptureExtension(async (): Promise<Browser> => double.browser, {});

    try {

      await capture.extension.connected(new AbortController().signal);

      assert.equal(first.connects.length, 1, "the handshake finds the worker and connects through it");

      // Chrome stops the held worker: its session detaches, and the browser lists no worker for the extension.
      (first.worker.client as unknown as { detached: boolean }).detached = true;
      targets = [];

      await assert.rejects(capture.extension.evaluate(NEVER_ABORTS, () => "query"),
        { constructor: Error, message: CAPTURE_WORKER_ABSENT_MESSAGE }, "a worker that has gone is reported with the absent message");

      targets = [makeTarget(CAPTURE_WORKER_URL, restarted)];

      assert.equal(await capture.extension.evaluate(NEVER_ABORTS, () => "query"), "from the restarted worker",
        "a worker Chrome started again is found from the listing");
      assert.equal(first.evaluations.length, 1, "the detached worker was never evaluated again");
      assert.equal(double.heldWaits, 0, "and no lookup ever held a wait");
    } finally {

      double.disconnect();
    }
  });

  test("waits under the caller's signal for a worker Chrome restarted mid-handshake, and connects through the worker that arrives", async () => {

    /* Until the hello has arrived the worker is still starting, so one found and then detached is waited for rather than read as absent. The first worker's
     * session detaches while the handshake's connect is in flight and the browser lists no worker for the extension, so the lookup holds a wait, and the
     * restarted worker arrives by a later target event and takes the connect.
     */
    const restarted = makeWorker();

    let targets = [] as Target[];

    const first = makeWorker({

      connect: async (double: WorkerDouble): Promise<unknown> => {

        // Chrome restarts this worker mid-connect: its session detaches, and its target leaves the list before the restarted worker's arrives.
        (double.worker.client as unknown as { detached: boolean }).detached = true;
        targets = [];

        throw new Error("Session closed. Most likely the worker has been closed.");
      }
    });

    targets = [makeTarget(CAPTURE_WORKER_URL, first)];

    const double = makeBrowser({ targets: () => targets });
    const capture = await launchWithCaptureExtension(async (): Promise<Browser> => double.browser, {});

    try {

      const connecting = capture.extension.connected(new AbortController().signal);

      // A lookup that read the worker as absent would end the handshake before any wait held, and the race hands that rejection to the row.
      await Promise.race([ double.firstHeld, connecting ]);

      const arrived = makeTarget(CAPTURE_WORKER_URL, restarted);

      targets = [arrived];
      double.createTarget(arrived);

      await connecting;

      assert.equal(first.connects.length, 1, "the first worker was handed the connect once");
      assert.deepEqual(restarted.connects, [{ port: capture.server.port, token: capture.server.token }], "and the restarted worker took it with this launch's address");
      assert.equal(double.heldWaits, 1, "the lookup waited for the restarted worker rather than reporting it absent");
    } finally {

      double.disconnect();
    }
  });

  test("ends an evaluate waiting for a worker that never appears with the disconnect, when the browser disconnects during the wait", async () => {

    const double = makeBrowser({ targets: () => [] });
    const capture = await launchWithCaptureExtension(async (): Promise<Browser> => double.browser, {});
    const evaluating = capture.extension.evaluate(NEVER_ABORTS, () => "query");

    assert.equal(double.heldWaits, 1, "the evaluate is waiting for a worker no target answers");

    double.disconnect();

    await assert.rejects(evaluating, { constructor: Error, message: CAPTURE_EXTENSION_GONE_MESSAGE },
      "the wait ends with the disconnect rather than holding the evaluate open");
  });

  test("ends an evaluate the worker has not answered when the caller's signal aborts, and issues none under a signal already aborted", async () => {

    /* Every evaluate runs under its caller's signal from start to finish. A worker that took the evaluate and never answers is waited on under that signal, so the
     * caller's bound ends the wait with its own reason. A signal already aborted issues nothing at all, checked ahead of the held worker, so the worker the first
     * evaluate found and holds is never asked again.
     */
    const worker = makeWorker({ answer: async (): Promise<unknown> => Promise.withResolvers<unknown>().promise });
    const double = makeBrowser({ targets: () => [makeTarget(CAPTURE_WORKER_URL, worker)] });
    const capture = await launchWithCaptureExtension(async (): Promise<Browser> => double.browser, {});

    try {

      const bound = new AbortController();
      const lapse = new Error("The caller's bound passed.");
      const evaluating = capture.extension.evaluate(bound.signal, () => "query");

      await immediate();

      assert.equal(worker.evaluations.length, 1, "precondition: the evaluate reached the worker, which has not answered");

      bound.abort(lapse);

      await assert.rejects(evaluating, (error: unknown) => error === lapse, "the caller's bound ends the wait with its own reason");

      const spent = new AbortController();
      const stale = new Error("The caller's bound had already passed.");

      spent.abort(stale);

      await assert.rejects(capture.extension.evaluate(spent.signal, () => "query"), (error: unknown) => error === stale,
        "an evaluate under a signal already aborted rejects with that signal's reason");
      assert.equal(worker.evaluations.length, 1, "and the held worker was never asked");
    } finally {

      double.disconnect();
    }
  });

  test("carries the launch's own lifetime on the handle, which the browser's disconnect aborts", async () => {

    // A call with no caller policy of its own runs under the launch's lifetime, so the handle exposes it, and it ends when the browser does.
    const double = makeBrowser({ targets: () => [] });
    const capture = await launchWithCaptureExtension(async (): Promise<Browser> => double.browser, {});

    assert.equal(capture.extension.lifetime.aborted, false, "a connected browser's lifetime is live");

    double.disconnect();

    assert.equal(capture.extension.lifetime.aborted, true, "and the disconnect aborts it");
    assert.equal((capture.extension.lifetime.reason as Error).message, CAPTURE_EXTENSION_GONE_MESSAGE, "with the disconnect's own reason");
  });
});

describe("getCaptureExtension", () => {

  test("answers the capture a launch registered for its browser, and refuses a browser no launch registered", async () => {

    const worker = makeWorker();
    const double = makeBrowser({ targets: () => [makeTarget(CAPTURE_WORKER_URL, worker)] });
    const capture = await launchWithCaptureExtension(async (): Promise<Browser> => double.browser, {});

    try {

      assert.equal(getCaptureExtension(double.browser), capture, "the launch's own capture answers for its browser");
      assert.throws(() => getCaptureExtension({} as unknown as Browser), { constructor: Error, message: CAPTURE_EXTENSION_ABSENT_MESSAGE },
        "a browser no launch registered has no capture extension");
    } finally {

      double.disconnect();
    }
  });
});
