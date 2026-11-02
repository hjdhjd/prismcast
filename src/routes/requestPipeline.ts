/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * requestPipeline.ts: The request pipeline PrismCast, its e2e harness and the unit apps whose routes read a body share.
 */
import type { Express } from "express";
import express from "express";
import { handleRequestError } from "../utils/index.ts";

/**
 * Installs the request pipeline on an Express application: the body parsers, then the routes the setup function registers, then the request error handler. Every
 * application whose routes read a body takes requests through it - the main application with every route, the e2e harness the same way, and a unit suite's app
 * with only the routes it mounts - so each one parses, routes and answers its errors in one order. The pipeline closes with the error handling, so nothing may be
 * mounted on the application after it: a route or middleware mounted later would hand its errors to Express's own handler rather than PrismCast's.
 * @param app - The Express application.
 * @param setup - Registers the routes the application serves, called once between the body parsers and the error handling.
 */
export function installRequestPipeline(app: Express, setup: (app: Express) => void): void {

  // The urlencoded parser reads the debug page's form post, and the JSON parser reads every other body the routes take, the configuration page's included.
  app.use(express.urlencoded({ extended: true }));
  app.use(express.json());

  setup(app);

  // The request error handler goes last, so it receives what every route above raises.
  app.use(handleRequestError);
}
