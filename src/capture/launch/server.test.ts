/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * server.test.ts: Unit tests for one launch's capture server, run against the real server and real ws clients on the loopback address: where it listens, how
 * it routes the control connection and each recording socket by the launch's token and the recording's index, what it refuses, and how it closes. Every row
 * closes its server, so the file holds nothing open once its last row settles.
 */

import { describe, test } from "node:test";
import { WebSocket } from "ws";
import assert from "node:assert/strict";
import { setImmediate as immediate } from "node:timers/promises";
import { once } from "node:events";
import { startCaptureServer } from "./server.ts";

// The token every row's server is started with.
const TOKEN = "launch-token";

/**
 * Opens a client to a server and waits for it to open.
 * @param port - The server's port.
 * @param path - The path and query the client connects with.
 * @returns The open client.
 */
async function connect(port: number, path: string): Promise<WebSocket> {

  const socket = new WebSocket("ws://127.0.0.1:" + String(port) + path);

  await once(socket, "open");

  return socket;
}

/**
 * Sends a hello on a control connection.
 * @param socket - The control connection.
 * @param token - The token the hello carries.
 */
function sayHello(socket: WebSocket, token: string): void {

  socket.send(JSON.stringify({ token, type: "hello" }));
}

/**
 * Reports whether a promise has settled, read after the event loop has run what was already queued.
 * @param promise - The promise.
 * @returns True once it has settled.
 */
async function hasSettled(promise: Promise<unknown>): Promise<boolean> {

  let settled = false;

  void promise.then(() => { settled = true; }, () => { settled = true; });

  await immediate();

  return settled;
}

describe("startCaptureServer", () => {

  test("listens on the loopback address on a port the operating system assigned, one server per call", async () => {

    const first = await startCaptureServer(TOKEN);
    const second = await startCaptureServer(TOKEN);

    try {

      assert.equal(first.address, "127.0.0.1", "the listening socket is bound to the loopback address alone");
      assert.ok(first.port > 0, "the server answers the port it was given");
      assert.notEqual(first.port, second.port, "each launch's server has a port of its own");

      const client = await connect(first.port, "/");

      assert.equal(client.readyState, WebSocket.OPEN, "the loopback address reaches the server");
      assert.equal(first.token, TOKEN, "and the server carries the token it was started with");
    } finally {

      await Promise.all([ first.close(), second.close() ]);
    }
  });

  test("resolves the control's hello once the control connection says hello with this launch's token", async () => {

    const server = await startCaptureServer(TOKEN);

    try {

      const control = await connect(server.port, "/");

      sayHello(control, TOKEN);

      await server.control.hello;

      assert.equal(await hasSettled(server.control.closed), false, "a control connection that is open has not closed");

      control.close();

      await server.control.closed;
    } finally {

      await server.close();
    }
  });

  test("closes a control connection whose hello carries another token, or whose first message is no hello at all", async () => {

    // A process on this machine that finds the port must not be able to pass for the document, so a connection that cannot prove the launch's token is ended
    // and the hello the gate waits on stays unsaid.
    const server = await startCaptureServer(TOKEN);

    try {

      const foreign = await connect(server.port, "/");
      const foreignClosed = once(foreign, "close");

      sayHello(foreign, "another-token");
      await foreignClosed;

      const garbled = await connect(server.port, "/");
      const garbledClosed = once(garbled, "close");

      garbled.send("not a hello");
      await garbledClosed;

      assert.equal(await hasSettled(server.control.hello), false, "neither connection said hello for this launch");
    } finally {

      await server.close();
    }
  });

  test("closes a second control connection once one has said hello", async () => {

    const server = await startCaptureServer(TOKEN);

    try {

      const control = await connect(server.port, "/");

      sayHello(control, TOKEN);
      await server.control.hello;

      const second = await connect(server.port, "/");
      const secondClosed = once(second, "close");

      sayHello(second, TOKEN);
      await secondClosed;

      assert.equal(control.readyState, WebSocket.OPEN, "the first control connection stands");
    } finally {

      await server.close();
    }
  });

  test("hands a recording socket to the route its index names when it carries the token, and a route claims one socket", async () => {

    const server = await startCaptureServer(TOKEN);

    try {

      const routed = Promise.withResolvers<WebSocket>();

      server.routeRecording(5, (socket: WebSocket) => { routed.resolve(socket); });

      const client = await connect(server.port, "/?index=5&token=" + TOKEN);
      const socket = await routed.promise;
      const received = once(socket, "message");

      client.send(Buffer.from("chunk"));

      assert.equal(String((await received)[0]), "chunk", "the routed socket is the recording's own");

      const second = await connect(server.port, "/?index=5&token=" + TOKEN);

      await once(second, "close");
    } finally {

      await server.close();
    }
  });

  test("closes a recording socket that carries another token, names an index no route claims, or comes after its route was withdrawn", async () => {

    // The token is what keeps a local process that guesses an index from writing into a pending recording, and a route withdrawn by a start that failed must
    // never be claimed by a socket that arrives late.
    const server = await startCaptureServer(TOKEN);

    try {

      let claimed = 0;

      server.routeRecording(1, () => { claimed++; });

      const foreign = await connect(server.port, "/?index=1&token=another-token");

      await once(foreign, "close");

      const unrouted = await connect(server.port, "/?index=2&token=" + TOKEN);

      await once(unrouted, "close");

      const withdraw = server.routeRecording(3, () => { claimed++; });

      withdraw();

      const late = await connect(server.port, "/?index=3&token=" + TOKEN);

      await once(late, "close");

      assert.equal(claimed, 0, "no route was handed a socket it should not have");
    } finally {

      await server.close();
    }
  });

  test("close() ends every connection, stops listening, and settles the control's closed, once however often it is called", async () => {

    const server = await startCaptureServer(TOKEN);
    const control = await connect(server.port, "/");
    const controlClosed = once(control, "close");

    await Promise.all([ server.close(), server.close() ]);
    await controlClosed;
    await server.control.closed;

    const refused = new WebSocket("ws://127.0.0.1:" + String(server.port) + "/");
    const [failure] = await once(refused, "error") as [Error];

    assert.match(failure.message, /ECONNREFUSED/, "nothing listens on the port once the server has closed");
  });
});
