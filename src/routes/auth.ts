/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * auth.ts: Authentication routes for PrismCast channel login.
 */
import type { Express, Request, Response } from "express";
import { endLoginMode, getLoginStatus, startLoginMode } from "../browser/index.ts";
import { getAllServiceTags, getResolvedChannel, resolveServiceKey } from "../config/services.ts";
import { sendConflictError, sendNotFoundError, sendSuccess, sendValidationError } from "./config/http/envelope.ts";
import type { Nullable } from "../types/index.ts";
import { getDomainConfig } from "../config/profiles.ts";
import { getProviderBySlug } from "../browser/channelSelection.ts";

/* These routes manage the login workflow for TV provider authentication. Many streaming channels require users to authenticate with their TV provider (cable,
 * satellite, or streaming service) before content can be accessed.
 *
 * The login flow works as follows:
 * 1. User clicks a channel's login icon in the web UI, or starts a service's login, as Service Setup's login step does.
 * 2. POST /auth/login opens a browser tab with the channel's URL or the page the server chooses for the service, after any login page override for its domain.
 * 3. The browser window is kept on screen so the user can interact with it.
 * 4. User completes TV provider authentication.
 * 5. User clicks "Done" in the web UI (POST /auth/done) or closes the browser tab.
 * 6. The browser tab is closed and the window settles where the visibility policy puts it: minimized.
 *
 * During login mode, new stream requests are blocked to prevent interference.
 */

/**
 * Request body for POST /auth/login.
 */
interface LoginRequest {

  // The channel key to log in to (e.g., "nbc", "cnn"). Either channel, service or url must be provided.
  channel?: string;

  // The service tag to log in to (e.g., "fios", "hulu"), whose page the server chooses. Either channel, service or url must be provided.
  service?: string;

  // The URL to navigate to for login. Either channel, service or url must be provided.
  url?: string;
}

/**
 * Resolves the page a login started for a service opens: the guide page of the provider whose slug is the tag, else the home page of the domain the service list
 * gives the tag. The route's login page override step applies after this, so a provider whose guide page carries an override opens that override instead.
 * @param tag - The service tag (e.g., "fios", "disneyplus").
 * @returns The page to open, or null when no provider has the tag as its slug and the service list gives the tag no domain.
 */
export function resolveServiceLoginUrl(tag: string): Nullable<string> {

  const provider = getProviderBySlug(tag);

  if(provider) {

    return provider.guideUrl;
  }

  const domain = getAllServiceTags().find((entry) => (entry.tag === tag))?.domain;

  return domain ? "https://" + domain + "/" : null;
}

/**
 * Sets up authentication routes for channel login.
 * @param app - The Express application.
 */
export function setupAuthEndpoint(app: Express): void {

  /**
   * POST /auth/login - Start login mode for a channel, a service or a URL.
   *
   * Request body:
   * - channel: The channel key (e.g., "nbc") - will be resolved to URL
   * - service: The service tag (e.g., "fios") - will be resolved to the page the server chooses for it
   * - url: Direct URL to navigate to
   *
   * One of channel, service or url must be provided, and the first of them present, in that order, is the one used.
   */
  app.post("/auth/login", async (req: Request, res: Response): Promise<void> => {

    const body = req.body as LoginRequest;

    // Resolve URL from channel or service, or use provided URL.
    let url: string | undefined;

    if(body.channel) {

      // Resolve service selection and get the channel. This respects both user-defined channel overrides and service selections (e.g., Disney+ vs ESPN.com).
      const resolvedKey = resolveServiceKey(body.channel);
      const channel = getResolvedChannel(resolvedKey);

      if(!channel) {

        sendNotFoundError(res, "Channel not found.");

        return;
      }

      url = channel.url;
    } else if(body.service) {

      // The server chooses a service's page because it holds the provider registry and the service list, so every client that logs in by service opens the
      // same page.
      const serviceUrl = resolveServiceLoginUrl(body.service);

      if(!serviceUrl) {

        sendNotFoundError(res, "Service not found.");

        return;
      }

      url = serviceUrl;
    } else if(body.url) {

      url = body.url;
    }

    if(!url) {

      sendValidationError(res, "Either channel, service or url must be provided.");

      return;
    }

    // Check if the domain has a login URL override. Some sites (e.g., Fox.com) show different authentication options on their homepage vs their player page.
    const domainConfig = getDomainConfig(url);

    if(domainConfig?.loginUrl) {

      url = domainConfig.loginUrl;
    }

    const result = await startLoginMode(url);

    if(result.success) {

      sendSuccess(res, { message: "Login mode started. Complete authentication in the browser window." });
    } else {

      sendConflictError(res, result.error ?? "Login mode could not be started.");
    }
  });

  /**
   * POST /auth/done - End login mode.
   *
   * Called when the user clicks "Done" in the web UI to indicate authentication is complete.
   */
  app.post("/auth/done", async (_req: Request, res: Response): Promise<void> => {

    await endLoginMode();

    sendSuccess(res, { message: "Login mode ended." });
  });

  /**
   * GET /auth/status - Get current login status.
   *
   * Returns whether login mode is active and details about the current login session.
   */
  app.get("/auth/status", (_req: Request, res: Response): void => {

    const status = getLoginStatus();

    res.json(status);
  });
}
