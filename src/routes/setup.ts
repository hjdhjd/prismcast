/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * setup.ts: Route aggregator for PrismCast.
 */

import type { Express } from "express";
import { setupAssetEndpoints } from "./endpoints/assets.ts";
import { setupAuthEndpoint } from "./endpoints/auth.ts";
import { setupCdpEndpoint } from "./endpoints/cdp.ts";
import { setupChannelsEndpoint } from "./endpoints/channels.ts";
import { setupConfigEndpoint } from "./config/setup.ts";
import { setupDebugEndpoint } from "./endpoints/debug.ts";
import { setupHLSRoutes } from "./endpoints/hls.ts";
import { setupHealthEndpoint } from "./endpoints/health.ts";
import { setupLogsEndpoint } from "./endpoints/logs.ts";
import { setupMpegTsRoutes } from "./endpoints/mpegts.ts";
import { setupPlayEndpoint } from "./endpoints/play.ts";
import { setupPlaylistEndpoint } from "./endpoints/playlist.ts";
import { setupPrerollRoutes } from "../streaming/packaging/preroll.ts";
import { setupRootEndpoint } from "./root/landing.ts";
import { setupServicesEndpoint } from "./endpoints/services.ts";
import { setupStaticEndpoint } from "./endpoints/static.ts";
import { setupStreamsEndpoint } from "./endpoints/streams.ts";
import { setupStylesheetEndpoint } from "./endpoints/stylesheet.ts";
import { setupUpgradeEndpoint } from "./endpoints/upgrade.ts";
import { writeProtectiveHeaders } from "./http/protectiveHeaders.ts";

/* This module aggregates all route setup functions and provides a single function to configure all HTTP endpoints on the Express application.
 */

/**
 * Configures all HTTP endpoints on the Express application, and the protective headers every endpoint a player does not fetch answers with.
 * @param app - The Express application.
 */
export function setupRoutes(app: Express): void {

  /* The routes a player or a DVR fetches register first, then the protective headers, then every other route. Express runs a middleware ahead of every route
   * registered after it, so a route registered after the protective headers carries them, and only an answer a player fetches stands before them, as lean as
   * a player needs and with none of a page's headers. A route added later registers below the middleware unless a player fetches it.
   */
  setupHLSRoutes(app);
  setupMpegTsRoutes(app);
  setupPlayEndpoint(app);
  setupPlaylistEndpoint(app);
  setupPrerollRoutes(app);

  app.use(writeProtectiveHeaders);

  setupAssetEndpoints(app);
  setupAuthEndpoint(app);
  setupCdpEndpoint(app);
  setupChannelsEndpoint(app);
  setupConfigEndpoint(app);
  setupDebugEndpoint(app);
  setupHealthEndpoint(app);
  setupLogsEndpoint(app);
  setupServicesEndpoint(app);
  setupRootEndpoint(app);
  setupStaticEndpoint(app);
  setupStreamsEndpoint(app);
  setupStylesheetEndpoint(app);
  setupUpgradeEndpoint(app);
}
