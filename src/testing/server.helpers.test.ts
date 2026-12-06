/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * server.helpers.test.ts: Unit tests for the shared test-server close. Each row closes a real HTTP server, because what the close guarantees is about the
 * server's sockets: that it ends with a request still open on one, and that it resolves on a server whose own close reports an error.
 */

import { describe, test } from "node:test";
import type { AddressInfo } from "node:net";
import assert from "node:assert/strict";
import { closeServer } from "./server.helpers.ts";
import { connect } from "node:net";
import { createServer } from "node:http";

describe("closeServer", () => {

  test("closes a server with a request still open on it, ending that request's connection", async () => {

    // The handler never answers, so the request it receives stays open, as a row's request does when the row fails before its response arrives. A close that
    // waited for that connection to end would hold this row until the runner's timeout.
    const received = Promise.withResolvers<null>();
    const listening = Promise.withResolvers<null>();
    const socketClosed = Promise.withResolvers<null>();
    const server = createServer(() => { received.resolve(null); });

    server.listen(0, "127.0.0.1", () => { listening.resolve(null); });
    await listening.promise;

    const socket = connect((server.address() as AddressInfo).port, "127.0.0.1");

    socket.on("error", () => { /* The close resets the connection, which the row reads through the socket's close. */ });
    socket.on("close", () => { socketClosed.resolve(null); });
    socket.write("GET / HTTP/1.1\r\nHost: server.helpers.test\r\n\r\n");

    await received.promise;
    await closeServer(server);

    assert.equal(server.listening, false, "the server is closed");

    await socketClosed.promise;
  });

  test("resolves on a server that never listened, whose own close reports an error", async () => {

    // A server that is not running hands its close callback an error, and a teardown awaiting the close has nothing to do with it.
    await assert.doesNotReject(closeServer(createServer()), "the close resolves whatever error its callback reports");
  });
});
