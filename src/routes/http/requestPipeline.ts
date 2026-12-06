/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * requestPipeline.ts: The request pipeline PrismCast, its integration harness and the unit apps whose routes read a body share.
 */

import { BYTES_PER_MEGABYTE, handleRequestError } from "../../utils/index.ts";
import { handleClientRequestError, recordEmptyRequestBody } from "../config/http/envelope.ts";
import type { Express } from "express";
import express from "express";

/* The largest request body the parsers read, in bytes. The largest body a user sends is an import file - a settings or channels export, or an M3U playlist
 * carried in a JSON string - and the parsers' own default of 100 KB refuses a long channel list, so the one limit sits well above any import file a user keeps.
 */
export const REQUEST_BODY_LIMIT_BYTES = 10 * BYTES_PER_MEGABYTE;

/**
 * Installs the request pipeline on an Express application: Express's banner turned off, the body parsers, then the routes the setup function registers, then
 * the error handling. Every application whose routes read a body takes requests through it - the main application with every route, the integration harness the same
 * way, and a unit suite's app with only the routes it mounts - so each one parses, routes and answers its errors in one order. The pipeline closes with the error
 * handling, so nothing may be mounted on the application after it: a route or middleware mounted later would hand its errors to Express's own handler rather
 * than PrismCast's.
 * @param app - The Express application.
 * @param setup - Registers the routes the application serves, called once between the body parsers and the error handling.
 */
export function installRequestPipeline(app: Express, setup: (app: Express) => void): void {

  // Express names itself on every answer through its X-Powered-By header unless the application's setting turns it off, which tells anyone who asks what the
  // server runs and helps no client, so the application answers without it, a stream's answers among them.
  app.disable("x-powered-by");

  // The urlencoded parser reads the debug page's form post, and the JSON parser reads every other body the routes take, the configuration page's included. Each
  // reads up to the one limit and hands the bytes it read to recordEmptyRequestBody before it parses them, which records a read of zero bytes: a parser makes
  // an empty object of zero bytes however the request was framed, and that record is how the body reader refuses such a request as carrying no body.
  app.use(express.urlencoded({ extended: true, limit: REQUEST_BODY_LIMIT_BYTES, verify: recordEmptyRequestBody }));
  app.use(express.json({ limit: REQUEST_BODY_LIMIT_BYTES, verify: recordEmptyRequestBody }));

  setup(app);

  // A client error the router or the parsers raise is answered with its own status in the error envelope, and every other error goes on to the request error
  // handler, which goes last so it receives what everything above raises.
  app.use(handleClientRequestError);
  app.use(handleRequestError);
}
