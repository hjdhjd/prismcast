/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * auth.ts: Authentication routes for PrismCast TV provider login.
 */
import type { Express, Request, Response } from "express";
import { endLoginMode, getLoginStatus, startLoginMode } from "../browser/index.ts";
import { getAllServiceTags, getFirstSource, getResolvedChannel } from "../config/services.ts";
import { readRequestBody, sendConflictError, sendNotFoundError, sendSuccess, sendValidationError } from "./config/http/envelope.ts";
import type { LoginModeStatus } from "./auth.shared.ts";
import type { Nullable } from "../types/index.ts";
import { clearSignInNeedsLogin } from "../config/health.ts";
import { getSignIn } from "../providers/index.ts";
import { readTextField } from "../utils/index.ts";
import { resolveLoginPage } from "../config/profiles.ts";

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
 * 7. PrismCast checks the login of the service the login was started for, or of the sign-in record its page's address belongs to for a login started by channel
 *    or by URL: a provider's with a fresh read of its guide, and a sign-in row's, whose service has no guide, with a fresh read of its page.
 *
 * During login mode, new stream requests are blocked to prevent interference.
 *
 * A service or a site flagged as needing login stays flagged until a confirmed login, so POST /auth/dismiss gives the user the other way out: it dismisses the
 * alert's row without a login by clearing the flag, under the id of its sign-in record for a service and under the site's own domain for a site no provider
 * owns, and a later tune, guide read or session renewal that finds the login page flags it again.
 */

/**
 * Request body for POST /auth/dismiss, as the client's JSON carries it. Each field reads as unknown, and the route reads each through readTextField.
 */
interface DismissRequest {

  // The domain of a site no provider owns whose login alert row to dismiss (e.g., "example.com"), read when the body carries no service.
  domain?: unknown;

  // The service tag whose login alert row to dismiss (e.g., "fios"), the id of its sign-in record.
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
 * Resolves the page a login started for a service opens: the start page of the sign-in record whose id is the tag, else the home page of the domain the service
 * list gives the tag. The route opens the page resolveLoginPage answers for it, the one login page override, so a page whose domain carries an override opens
 * that override instead.
 * @param tag - The service tag (e.g., "fios", "disneyplus").
 * @returns The page to open, or null when no sign-in record has the tag as its id and the service list gives the tag no domain.
 */
export function resolveServiceLoginUrl(tag: string): Nullable<string> {

  const signIn = getSignIn(tag);

  if(signIn) {

    return signIn.startPage;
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

      // The server chooses a service's page because it holds the sign-in records and the service list, so every client that logs in by service opens the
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

    // The login opens the page the one login page override answers, which an automatic login's attempt reads as well. Some sites (e.g., Fox.com) show
    // different authentication options on their homepage vs their player page.
    const result = await startLoginMode(resolveLoginPage(url), service);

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
   * - service: The service tag (e.g., "fios") of the sign-in record whose needs-login flag to clear
   * - domain: The domain (e.g., "example.com") of a site no provider owns whose needs-login flag to clear, read when no service is given
   *
   * A sign-in's flag lives under its record's id, so that is the key a service's dismissal clears, and a tag no record holds as its id answers not found,
   * since a tag names no record of its own. A site's flag lives under its own domain, which the dismissal clears as given, as a site's alone, so a domain a
   * sign-in record holds clears nothing of that record's. A domain that is not flagged answers success with nothing to clear.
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

      clearSignInNeedsLogin({ domain, kind: "site" });

      sendSuccess(res);

      return;
    }

    const signIn = getSignIn(service);

    if(!signIn) {

      sendNotFoundError(res, "Service not found.");

      return;
    }

    clearSignInNeedsLogin({ id: signIn.id, kind: "signIn" });

    sendSuccess(res);
  });

  /**
   * GET /auth/status - Get current login status.
   *
   * Returns whether login mode is active and details about the current login session.
   */
  app.get("/auth/status", (_req: Request, res: Response): void => {

    const status = getLoginStatus();

    res.json(status satisfies LoginModeStatus);
  });
}
