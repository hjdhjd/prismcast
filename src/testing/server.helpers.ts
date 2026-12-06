/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * server.helpers.ts: HTTP server test helpers. Exposes closeServer, the one close every suite that binds a test server awaits in its teardown.
 */

import type { Server } from "node:http";

/**
 * Closes a test server and resolves once its close callback runs, whatever error the callback reports. Every connection still open is closed first, because
 * server.close() stops new connections but waits for the open ones to end: a row that fails with its request outstanding would otherwise hold the close, and the
 * suite's after hook awaiting it, open until the runner's timeout. The close's error is not raised, because the teardown awaiting it has nothing left to do
 * with a server that is already down.
 * @param server - The server to close.
 * @returns Resolves once the server has closed.
 */
export async function closeServer(server: Server): Promise<void> {

  // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
  const { promise, resolve } = Promise.withResolvers<void>();

  server.closeAllConnections();
  server.close(() => { resolve(); });

  return promise;
}
