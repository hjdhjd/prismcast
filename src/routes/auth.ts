/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * auth.ts: Authentication routes for PrismCast TV provider login.
 */
import type { Express, Request, Response } from "express";
import { endLoginMode, getLoginStatus, startLoginMode } from "../browser/index.ts";
import { getAllServiceTags, getFirstSource, getResolvedChannel } from "../config/services.ts";
import { getProviderBySlug, resolveProviderAuthDomain } from "../browser/channelSelection.ts";
import { readRequestBody, sendConflictError, sendNotFoundError, sendSuccess, sendValidationError } from "./config/http/envelope.ts";
import type { Nullable } from "../types/index.ts";
import { clearDomainAuthRequirement } from "../config/health.ts";
import { getDomainConfig } from "../config/profiles.ts";
import { readTextField } from "../utils/index.ts";

/* These routes manage the login workflow for TV provider authentication. Many streaming channels require users to authenticate with their TV provider (cable,
 * satellite, or streaming service) before content can be accessed.
 *
 * The login flow works as follows:
 * 1. User presses Log in in a channel's login panel, which its login icon opens in the web UI, or starts a service's login, as Service Setup's login step does.
 * 2. POST /auth/login opens a browser tab with the channel's URL or the page the server chooses for the service, after any login page override for its domain.
 * 3. The browser window is kept on screen so the user can interact with it.
 * 4. User completes TV provider authentication.
 * 5. User clicks "Done" in the web UI (POST /auth/done) or closes the browser tab.
 * 6. The browser tab is closed and the window settles where the visibility policy puts it: minimized.
 * 7. PrismCast checks the login with a fresh read of the guide of the service the login was started for, or of every provider on its page's domain for a login
 *    started by channel or by URL.
 *
 * During login mode, new stream requests are blocked to prevent interference.
 *
 * A service or a site flagged as needing login stays flagged until a confirmed login, so POST /auth/dismiss gives the user the other way out: it dismisses the
 * alert's row without a login by clearing the flag, on the provider's domain for a service and on the site's own domain for a site no provider owns, and a later
 * tune, guide read or session renewal that finds the login page flags it again.
 */

/**
 * Request body for POST /auth/dismiss, as the client's JSON carries it. Each field reads as unknown, and the route reads each through readTextField.
 */
interface DismissRequest {

  // The domain of a site no provider owns whose login alert row to dismiss (e.g., "example.com"), read when the body carries no service.
  domain?: unknown;

  // The service tag whose login alert row to dismiss (e.g., "fios"), a provider's slug.
  service?: unknown;
}

/**
 * Request body for POST /auth/login, as the client's JSON carries it. Each field reads as unknown, and the route reads each through readTextField.
 */
interface LoginRequest {

  // The channel key to log in to (e.g., "nbc", "cnn"). Either channel, service or url must be provided.
  channel?: unknown;

  // The service tag to log in to (e.g., "fios", "hulu"), whose page the server chooses. Either channel, service or url must be provided.
  service?: unknown;

  // The URL to navigate to for login. Either channel, service or url must be provided.
  url?: unknown;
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
 * Sets up authentication routes for TV provider login.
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

    const body = readRequestBody<LoginRequest>(req, res);

    if(!body) {

      return;
    }

    // Each field is read through readTextField: a value that is not a string reads as empty, so a request naming nothing usable answers the required sentence
    // below.
    const channelKey = readTextField(body.channel);
    const serviceTag = readTextField(body.service);
    const requestedUrl = readTextField(body.url);

    // Resolve URL from channel or service, or use provided URL. A login by service also carries its tag into the session, which the check after the login names;
    // a login by channel or by URL carries none.
    let service: Nullable<string> = null;
    let url: string | undefined;

    if(channelKey) {

      // Take the channel's first source and get the channel. This respects both user-defined channel overrides and its source order (e.g., Disney+ vs ESPN.com).
      const resolvedKey = getFirstSource(channelKey);
      const channel = getResolvedChannel(resolvedKey);

      if(!channel) {

        sendNotFoundError(res, "Channel not found.");

        return;
      }

      url = channel.url;
    } else if(serviceTag) {

      // The server chooses a service's page because it holds the provider registry and the service list, so every client that logs in by service opens the
      // same page.
      const serviceUrl = resolveServiceLoginUrl(serviceTag);

      if(!serviceUrl) {

        sendNotFoundError(res, "Service not found.");

        return;
      }

      service = serviceTag;
      url = serviceUrl;
    } else if(requestedUrl) {

      url = requestedUrl;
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

    const result = await startLoginMode(url, service);

    if(result.success) {

      sendSuccess(res, { message: "Login mode started. Finish logging in through the browser window." });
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
   * POST /auth/dismiss - Dismiss a service's or a site's login alert row.
   *
   * Request body:
   * - service: The service tag (e.g., "fios") of the provider whose needs-login flag to clear
   * - domain: The domain (e.g., "example.com") of a site no provider owns whose needs-login flag to clear, read when no service is given
   *
   * A provider's flag lives on the registrable domain of its guide page, so that is the domain a service's dismissal clears, and a tag no provider has as its
   * slug answers not found, since a tag names no domain of its own. A site's flag lives on its own domain, which the dismissal clears as given. A domain that is
   * not flagged answers success with nothing to clear.
   */
  app.post("/auth/dismiss", (req: Request, res: Response): void => {

    const body = readRequestBody<DismissRequest>(req, res);

    if(!body) {

      return;
    }

    // Each field is read through readTextField as the login's are, so a value that is not a string reads as absent, and a body naming neither answers the
    // required sentence.
    const service = readTextField(body.service);

    if(!service) {

      const domain = readTextField(body.domain);

      if(!domain) {

        sendValidationError(res, "A service or a domain must be provided.");

        return;
      }

      clearDomainAuthRequirement(domain);

      sendSuccess(res);

      return;
    }

    const provider = getProviderBySlug(service);

    if(!provider) {

      sendNotFoundError(res, "Service not found.");

      return;
    }

    clearDomainAuthRequirement(resolveProviderAuthDomain(provider));

    sendSuccess(res);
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
