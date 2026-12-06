/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * refusals.ts: The answers a refused request gets.
 */

import type { Response } from "express";
import type { SetupFailureStatus } from "../registry.ts";
import { StreamSetupError } from "../setup/setupFailure.ts";
import { sendTextError } from "../../utils/index.ts";

// Login mode error body used by validateChannel(), handlePlayStream() and a walk login mode stopped, to ensure consistent response format.
export const LOGIN_MODE_BODY: { readonly error: string; readonly message: string } = {

  error: "Login in progress",
  message: "Please finish logging in before starting new streams."
};

/**
 * Sends a validation error response to the client: a string body as plain text through sendTextError, and an object body as JSON through res.json.
 * @param validation - The failed validation result.
 * @param res - Express response object.
 */
export function sendValidationError(validation: { body: Record<string, string> | string; statusCode: number }, res: Response): void {

  if(typeof validation.body === "object") {

    res.status(validation.statusCode).json(validation.body);
  } else {

    sendTextError(res, validation.statusCode, validation.body);
  }
}

/**
 * Describes a stream setup failure as the status and message the client is answered with. A StreamSetupError carries its own status and user-facing text, which is
 * the meaning the setup path assigned to the failure; anything else is unexpected and the client learns nothing beyond a 500.
 * @param error - The error a setup path produced.
 * @returns The status and message this failure answers with.
 */
export function describeSetupFailure(error: unknown): SetupFailureStatus {

  if(error instanceof StreamSetupError) {

    return { statusCode: error.statusCode, userMessage: error.userMessage };
  }

  return { statusCode: 500, userMessage: "Internal server error." };
}

/**
 * Sends a described setup failure to the client. Every streaming route answers a setup failure through here, so one failure means one response shape no matter
 * which route the client arrived on.
 *
 * A 503 carries both back-off headers on every route: Channels DVR reads Retry-After and waits instead of retrying in a tight loop, and an HDHomeRun client reads
 * X-HDHomeRun-Error to tell a busy tuner apart from a broken one. A response whose headers are already flushed can carry no status at all, so it is ended and the
 * client sees the connection close.
 *
 * Logging stays with the callers: each route describes its own failure in its own words and at its own level.
 * @param failure - The described failure, from describeSetupFailure or from a literal the caller composed.
 * @param res - Express response object.
 */
export function sendSetupFailure(failure: SetupFailureStatus, res: Response): void {

  if(res.headersSent) {

    res.end();

    return;
  }

  if(failure.statusCode === 503) {

    res.setHeader("Retry-After", "10");
    res.setHeader("X-HDHomeRun-Error", "All Tuners In Use");
  }

  sendTextError(res, failure.statusCode, failure.userMessage);
}
