/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * server.ts: The WebSocket server one launch's capture extension connects back to.
 *
 * There is one server per launch, bound to the loopback address on a port the operating system assigns, and closed with the browser it serves, so a relaunch
 * starts from a server of its own and a process that never launches Chrome opens no port at all. Every connection names itself. The offscreen document's control
 * connection carries no index and proves itself with a hello whose token is this launch's; each recording socket carries its index and the same token in its
 * query string. A connection that proves nothing is closed, so a process on this machine that finds the port still cannot pass for the document or write into a
 * recording.
 */

import type { CaptureHost, Hello } from "../protocol.ts";
import type { RawData, WebSocket } from "ws";
import type { AddressInfo } from "node:net";
import type { IncomingMessage } from "node:http";
import { WebSocketServer } from "ws";
import { once } from "node:events";

// The loopback address the server binds, held to the protocol's literal so the offscreen document dials the same one.
const CAPTURE_HOST: CaptureHost = "127.0.0.1";

/**
 * What the control connection reports: that the document said hello with this launch's token, and that its connection has since closed.
 */
export interface CaptureControl {

  // Settles once the control connection closes, or once the server closes before any control connection said hello.
  readonly closed: Promise<void>;

  // Resolves once the offscreen document's control connection said hello with this launch's token. It never rejects, so a caller bounds it.
  readonly hello: Promise<void>;
}

/**
 * One launch's server.
 */
export interface CaptureServer {

  // The address the listening socket reports, the loopback address the server binds.
  readonly address: string;

  // Closes every connection and stops listening. Safe to call more than once, and every call resolves once the server has stopped.
  close(): Promise<void>;

  readonly control: CaptureControl;

  // The port the operating system assigned.
  readonly port: number;

  // Hands the socket that arrives for an index to a listener. A route claims one socket, and the closure it returns withdraws a route nothing has claimed.
  routeRecording(index: number, onSocket: (socket: WebSocket) => void): () => void;

  // The launch's token, which the hello and every recording socket carry.
  readonly token: string;
}

/**
 * Reads whether a control connection's first message is a hello carrying a token. A message that is not one, not text or not JSON, simply reads as false.
 * @param data - The message.
 * @param token - The token the hello has to carry.
 * @returns True for a hello carrying that token.
 */
function isHello(data: RawData, token: string): boolean {

  // ws hands a text message over as one Buffer, so anything else is no hello.
  if(!Buffer.isBuffer(data)) {

    return false;
  }

  try {

    const message = JSON.parse(data.toString("utf8")) as Partial<Hello> | null;

    return (message?.type === "hello") && (message.token === token);
  } catch {

    return false;
  }
}

/**
 * Starts one launch's server on the loopback address and a port the operating system assigns.
 * @param token - The launch's token, which every connection to the server has to carry.
 * @returns The listening server.
 * @throws When the server cannot listen.
 */
export async function startCaptureServer(token: string): Promise<CaptureServer> {

  const server = new WebSocketServer({ host: CAPTURE_HOST, port: 0 });

  // A server that cannot bind emits an error rather than listening, and the wait rejects with it, so a refused bind reaches the caller.
  await once(server, "listening");

  // A server bound to a host and a port reports its address as an AddressInfo; the string form belongs to a pipe.
  const { address, port } = server.address() as AddressInfo;
  const routes = new Map<string, (socket: WebSocket) => void>();
  // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
  const closed = Promise.withResolvers<void>();
  // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
  const hello = Promise.withResolvers<void>();

  let closing: Promise<void> | null = null;
  let controlled = false;

  // The control connection has to say hello first. Anything else, a second document's hello among it, ends the connection.
  const acceptControl = (socket: WebSocket): void => {

    socket.once("message", (data: RawData, isBinary: boolean) => {

      if(controlled || isBinary || !isHello(data, token)) {

        socket.close();

        return;
      }

      controlled = true;

      socket.once("close", () => { closed.resolve(); });
      hello.resolve();
    });
  };

  server.on("connection", (socket: WebSocket, request: IncomingMessage) => {

    // ws reports a protocol fault on a socket as an error and then closes it, and the close is the fact every owner here acts on, so the error needs a listener
    // only to keep it from ending the process.
    socket.on("error", () => {

      // The close that follows is what tells the socket's owner.
    });

    const query = new URL(request.url ?? "/", "ws://" + CAPTURE_HOST).searchParams;
    const index = query.get("index");

    if(index === null) {

      acceptControl(socket);

      return;
    }

    const route = (query.get("token") === token) ? routes.get(index) : undefined;

    if(!route) {

      socket.close();

      return;
    }

    routes.delete(index);
    route(socket);
  });

  const close = async (): Promise<void> => {

    closing ??= (async (): Promise<void> => {

      routes.clear();

      for(const client of server.clients) {

        client.terminate();
      }

      // The server's own close stops listening, and its callback fires once the listener has gone, which is the moment the port is free again.
      // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
      const stopped = Promise.withResolvers<void>();

      server.close(() => { stopped.resolve(); });

      await stopped.promise;

      closed.resolve();
    })();

    return closing;
  };

  // An error after the server listens leaves it unable to serve, so it closes, and the close settles everything that waits on the control connection.
  server.on("error", () => { void close(); });

  const routeRecording = (index: number, onSocket: (socket: WebSocket) => void): (() => void) => {

    const key = String(index);

    routes.set(key, onSocket);

    return (): void => {

      if(routes.get(key) === onSocket) {

        routes.delete(key);
      }
    };
  };

  return { address, close, control: { closed: closed.promise, hello: hello.promise }, port, routeRecording, token };
}
