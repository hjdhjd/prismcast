/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * error-envelope.test.ts: Integration coverage for the HTTP error envelope contract across every endpoint registered under src/routes that uses the envelope
 * helpers. The contract documented in src/routes/config/http/envelope.ts is: every error response carries the shape `{ error: string, ...extensions, success:
 * false }` for top-level errors or `{ errors: Record<string, string>, success: false }` for field-level form errors; every success response that uses the
 * envelope helpers carries `{ success: true, ... }`. The client-side toast and error-handling logic depends on this shape - any endpoint that ships a
 * non-conforming envelope silently breaks the UI.
 *
 * Why this suite exists: per-endpoint suites cover behavior, but none asserts the cross-endpoint envelope-shape rule. A new endpoint that forgets to
 * call sendValidationError / sendErrorResponse / sendFormErrors and instead writes a raw `res.status(400).json({ error: "..." })` would slip past every per-endpoint
 * suite - the per-endpoint test would still pass because the endpoint's behavior is correct, but the envelope shape would be off and the client wouldn't know.
 *
 * Sweep scope:
 *
 *   ENDPOINT_SPECS below enumerates every endpoint registered by setupRoutes() whose validation surface is well-defined - both mutating endpoints (POST / PUT /
 *   PATCH / DELETE) AND read-side endpoints (GET) that use validation envelopes via query-parameter validation. The drift-check at the top of the suite walks
 *   app.router.stack at runtime, lists every GET / POST / PUT / PATCH / DELETE registered anywhere on the app, and asserts the same set is present in either
 *   ENDPOINT_SPECS or the EXCLUDED_ENDPOINTS list. A new endpoint added to production without a corresponding spec entry fails this check loud, before any
 *   sweep assertion runs - the SSOT for "what endpoints exist" is the runtime route stack, not the test fixture.
 *
 *   The sweep covers every endpoint that uses the envelope helpers, regardless of HTTP method: mutating endpoints (POST / PUT / PATCH / DELETE) across the full
 *   app, plus GET endpoints with validation envelopes (playlist.ts query-parameter rejections, config/profiles/export missing-key rejection, services/:slug/channels
 *   unknown-service rejection). The rich-payload form of sendValidationError / sendErrorResponse (`{ error, validTags, ... }`, `{ error, validFields, ... }`,
 *   `{ error, validDirections, ... }` - the diagnostic-context shapes the GET-validation endpoints emit) is part of the canonical contract, so one drift check and
 *   one sweep cover every envelope-helper endpoint regardless of method... validation envelopes on GET are not second-class. The sweep asserts the envelope marker
 *   (success: false) and the simple-vs-form variant (error vs errors), not the diagnostic extension fields themselves.
 *
 * Why drift-check via stack-walk and not via a production-side endpoint registry: three options were considered - (A) export an endpoint registry from production,
 * (B) walk Express's app.router.stack, (C) hardcode + drift-check the test list. Option C is used, with the drift-check implemented via stack-walk - hardcoded
 * test list as the SSOT for "which endpoints we exercise," runtime stack-walk as the SSOT for "what endpoints exist now." If they ever disagree, the drift
 * assertion fails and the maintainer adds the missing entry. Stack-walk reads the same
 * `app.router.stack` shape Express's own internals depend on. Express 5 exposes `app.router` as a public accessor (it was the `app._router` private field in
 * older Express), and the shape is stable, so the coupling is justified on its own terms. This suite is the sole stack-walk consumer in the codebase: the unit
 * suites at src/routes/config/services.test.ts and similar introspect route registrations through the makeExpressStub recorder, a different surface, not through
 * the real router stack. Option A is the eventual right answer (a production
 * registry would be referenced from both the route setup and this test), but extracting it is a production refactor; the test
 * runs without it and remains correct.
 *
 * The suite also holds the request pipeline's own answers: a request the router or the body parsers refuse is answered in the envelope at its own client
 * error status, on the harness and on the production app the boot builds, and a body up to the pipeline's limit is read. And every route that reads a body
 * answers a request carrying none with 400 and the reader's sentence: BODY_ROUTES lists those routes and READS_NO_BODY the rest, and a drift check of their
 * own holds every registered POST, PUT and PATCH route in exactly one of the two.
 *
 * What this suite does NOT assert: GET endpoints with no validation rejection path (read-only data responses, streaming endpoints, server-rendered HTML pages,
 * static assets - all of these are listed in EXCLUDED_ENDPOINTS with a one-line rationale per entry), and exception-only error envelopes whose 500 path
 * requires environmental fault injection (e.g., GET /logs whose 500 catch fires only on filesystem read failure - the envelope shape is asserted by the
 * sendErrorResponse rich-payload unit tests at src/routes/config/http/envelope.test.ts; integration coverage would require a production refactor to inject
 * the failure deterministically).
 */
import { bootApp, createIntegrationContext, initializePersistence, postJson } from "../../helpers/integration.helpers.ts";
import { describe, test } from "node:test";
import type { AddressInfo } from "node:net";
import type { Express } from "express";
import type { IncomingMessage } from "node:http";
import assert from "node:assert/strict";
import { closeServer } from "../../../src/testing.helpers.ts";
import { defaultBootServicesDeps } from "../../../src/app.ts";
import { forgeRecordText } from "../../helpers/undo.helpers.ts";
import { once } from "node:events";
import { request } from "node:http";
import { text as streamToText } from "node:stream/consumers";

/**
 * One registered endpoint specification. The body is what triggers a 4xx response from the handler; expectedStatus and expectedField document the response shape
 * the test asserts. registeredPath uses the literal path string Express records (e.g., "/config/channels/:key" for parameterized routes); requestPath is the
 * concrete URL the test actually hits, with placeholder values substituted (test-key for :key, nonexistent-tag for :tag, etc.).
 */
interface EndpointSpec {

  // Body to send. JSON-serialized for application/json content-type. Ignored for GET requests (which fetch refuses to send a body for).
  body?: unknown;

  // Which envelope variant we expect: "error" for `{ error: string, success: false }`, "errors" for `{ errors: Record<string, string>, success: false }`.
  expectedField: "error" | "errors";

  // HTTP status code to assert.
  expectedStatus: number;

  // HTTP method. GET is included for read-side endpoints with query-parameter validation; mutating methods cover the bulk of the surface.
  method: "DELETE" | "GET" | "PATCH" | "POST" | "PUT";

  // The literal request path the test hits (with substituted parameters and query string for GET-validation entries).
  requestPath: string;

  // The literal path Express recorded in app.router.stack (e.g., /config/channels/:key). Used for drift-check matching.
  registeredPath: string;
}

/* The single source of truth for "which endpoints this suite exercises." Drift-check at the bottom of the file validates that every registered route (GET / POST /
 * PUT / PATCH / DELETE) captured at runtime appears here or in EXCLUDED_ENDPOINTS - so a new endpoint cannot be added without a maintainer's deliberate decision
 * about whether to sweep its envelope or document its exclusion.
 *
 * Per-entry rationale: each body is the simplest input that triggers a 4xx response from the handler. Most are empty `{}` (the handler validates required
 * fields first); a few use `null` or specific shapes to trip type-check guards in the validator. The expectedField/expectedStatus values are what the production
 * code actually returns today - a regression that flipped the shape would fail the matching assertion.
 */
// Text in the shape of a signed record whose signature no process made, which every restore route refuses.
const UNSIGNED = forgeRecordText({});

const ENDPOINT_SPECS: readonly EndpointSpec[] = [

  // Channel CRUD - crud.ts.
  { body: {}, expectedField: "error", expectedStatus: 400, method: "POST", registeredPath: "/config/channels", requestPath: "/config/channels" },
  { body: {}, expectedField: "errors", expectedStatus: 400, method: "PUT", registeredPath: "/config/channels/:key", requestPath: "/config/channels/test-key" },
  { body: {}, expectedField: "error", expectedStatus: 400, method: "DELETE", registeredPath: "/config/channels/:key", requestPath: "/config/channels/test-key" },
  { body: {}, expectedField: "error", expectedStatus: 400, method: "PATCH", registeredPath: "/config/channels/:key", requestPath: "/config/channels/test-key" },
  { body: {}, expectedField: "error", expectedStatus: 400, method: "POST", registeredPath: "/config/channels/:key/revert",
    requestPath: "/config/channels/test-key/revert" },

  // A key the channel list lacks has no edit form, which trips sendNotFoundError.
  { expectedField: "error", expectedStatus: 404, method: "GET", registeredPath: "/config/channels/:key/edit-form",
    requestPath: "/config/channels/no-such-channel/edit-form" },

  // A key the channel list lacks has no login panel, which trips sendNotFoundError.
  { expectedField: "error", expectedStatus: 404, method: "GET", registeredPath: "/config/channels/:key/login-panel",
    requestPath: "/config/channels/no-such-channel/login-panel" },

  /* Channel bulk - bulk.ts. start=0 is a valid "clear mode" sentinel, which the handler's clearMode branch accepts, so we use sortField="invalid-sort-field" to
   * trip the sort-field guard, isChannelSortField.
   */
  { body: { sortField: "invalid-sort-field", start: 1 }, expectedField: "error", expectedStatus: 400, method: "POST",
    registeredPath: "/config/channels/auto-number", requestPath: "/config/channels/auto-number" },
  { body: {}, expectedField: "error", expectedStatus: 400, method: "POST", registeredPath: "/config/channels/bulk-tags", requestPath: "/config/channels/bulk-tags" },

  // hdhr-bulk requires its enabled state as a boolean, so an empty body trips "Enabled state (true/false) is required." before any channel is read.
  { body: {}, expectedField: "error", expectedStatus: 400, method: "POST", registeredPath: "/config/channels/hdhr-bulk", requestPath: "/config/channels/hdhr-bulk" },

  // Channel browse - browse.ts.
  { body: {}, expectedField: "error", expectedStatus: 400, method: "POST", registeredPath: "/config/channels/modify", requestPath: "/config/channels/modify" },

  // Channel import/export - importExport.ts.
  { body: { not: "valid-channels-shape" }, expectedField: "error", expectedStatus: 400, method: "POST",
    registeredPath: "/config/channels/import", requestPath: "/config/channels/import" },
  { body: {}, expectedField: "error", expectedStatus: 400, method: "POST", registeredPath: "/config/channels/import-m3u",
    requestPath: "/config/channels/import-m3u" },

  // Channel predefined - predefined.ts.
  { body: {}, expectedField: "error", expectedStatus: 400, method: "POST", registeredPath: "/config/channels/toggle-predefined",
    requestPath: "/config/channels/toggle-predefined" },
  { body: {}, expectedField: "error", expectedStatus: 400, method: "POST", registeredPath: "/config/channels/bulk-toggle-predefined",
    requestPath: "/config/channels/bulk-toggle-predefined" },

  // The restore of a scope's toggle refuses a body whose text holds no signature this process made.
  { body: { previous: UNSIGNED }, expectedField: "error", expectedStatus: 400, method: "POST", registeredPath: "/config/channels/restore-predefined",
    requestPath: "/config/channels/restore-predefined" },

  // Channel prefs - prefs.ts. display-prefs has a "visibleColumns must be an array" guard when visibleColumns is non-array; empty body succeeds (all fields optional).
  { body: { visibleColumns: "not-an-array" }, expectedField: "error", expectedStatus: 400, method: "POST",
    registeredPath: "/config/channels/display-prefs", requestPath: "/config/channels/display-prefs" },

  // Channel restore - restore.ts. A body whose text holds no signature this process made is refused.
  { body: { previous: UNSIGNED }, expectedField: "error", expectedStatus: 400, method: "POST", registeredPath: "/config/channels/restore",
    requestPath: "/config/channels/restore" },

  // Channel service - service.ts. The restore of the channel orders refuses a body whose text holds no signature this process made.
  { body: { previous: UNSIGNED }, expectedField: "error", expectedStatus: 400, method: "POST", registeredPath: "/config/channels/restore-sources",
    requestPath: "/config/channels/restore-sources" },
  { body: { order: "not-an-array" }, expectedField: "error", expectedStatus: 400, method: "PUT", registeredPath: "/config/channels/:key/sources",
    requestPath: "/config/channels/test-key/sources" },
  { body: { services: "not-an-array" }, expectedField: "error", expectedStatus: 400, method: "POST",
    registeredPath: "/config/service-order", requestPath: "/config/service-order" },
  { body: { enabled: "on" }, expectedField: "error", expectedStatus: 400, method: "POST",
    registeredPath: "/config/automatic-ranking", requestPath: "/config/automatic-ranking" },
  { body: { anchored: "on", service: "hulu" }, expectedField: "error", expectedStatus: 400, method: "POST",
    registeredPath: "/config/service-anchors", requestPath: "/config/service-anchors" },
  { body: { enabled: "on", service: "hulu" }, expectedField: "error", expectedStatus: 400, method: "POST",
    registeredPath: "/config/automatic-login", requestPath: "/config/automatic-login" },

  // Tags - tags.ts.
  { body: {}, expectedField: "error", expectedStatus: 400, method: "POST", registeredPath: "/config/tags", requestPath: "/config/tags" },
  { body: {}, expectedField: "error", expectedStatus: 404, method: "DELETE", registeredPath: "/config/tags/:tag", requestPath: "/config/tags/nonexistent-tag" },
  { body: {}, expectedField: "error", expectedStatus: 400, method: "POST", registeredPath: "/config/tags/rename", requestPath: "/config/tags/rename" },
  { body: {}, expectedField: "error", expectedStatus: 400, method: "POST", registeredPath: "/config/tags/restore", requestPath: "/config/tags/restore" },

  // Profiles - services.ts.
  { body: {}, expectedField: "error", expectedStatus: 400, method: "POST", registeredPath: "/config/profiles", requestPath: "/config/profiles" },
  { body: {}, expectedField: "error", expectedStatus: 404, method: "DELETE", registeredPath: "/config/profiles/:key",
    requestPath: "/config/profiles/nonexistent-profile" },
  { body: {}, expectedField: "error", expectedStatus: 400, method: "POST", registeredPath: "/config/profiles/import", requestPath: "/config/profiles/import" },
  { body: { previous: UNSIGNED }, expectedField: "error", expectedStatus: 400, method: "POST", registeredPath: "/config/profiles/restore",
    requestPath: "/config/profiles/restore" },
  { body: {}, expectedField: "error", expectedStatus: 400, method: "POST", registeredPath: "/config/profiles/test", requestPath: "/config/profiles/test" },
  { body: {}, expectedField: "error", expectedStatus: 400, method: "POST", registeredPath: "/config/profiles/test/check",
    requestPath: "/config/profiles/test/check" },

  // Settings - settings.ts. Settings POST validates per-field via CONFIG_METADATA; an out-of-range port produces a `{ errors }` response.
  { body: { server: { port: 0 } }, expectedField: "errors", expectedStatus: 400, method: "POST", registeredPath: "/config", requestPath: "/config" },

  // Settings import - an array body trips the request body reader's object check at the entry of the import handler. An empty `{}` is refused as well, as a
  // file holding no settings, ahead of the schema validation whose surface follows CONFIG_METADATA.
  { body: [], expectedField: "error", expectedStatus: 400, method: "POST", registeredPath: "/config/import", requestPath: "/config/import" },

  // Restart-now - the validation error fires when the process is not running under a service manager; the integration harness runs the app under node directly,
  // so isRunningAsService() returns false and the 400 path is reliably exercised.
  { body: {}, expectedField: "error", expectedStatus: 400, method: "POST", registeredPath: "/config/restart-now", requestPath: "/config/restart-now" },

  /* Auth - auth.ts. A login body without channel, service or url trips the "Either channel, service or url must be provided." validation, and a dismissal body
   * without a service or a domain trips "A service or a domain must be provided.", each at the entry of its handler. Safe to exercise: the login short-circuits
   * before startLoginMode is called, and the dismissal before any health state is touched.
   */
  { body: {}, expectedField: "error", expectedStatus: 400, method: "POST", registeredPath: "/auth/login", requestPath: "/auth/login" },
  { body: {}, expectedField: "error", expectedStatus: 400, method: "POST", registeredPath: "/auth/dismiss", requestPath: "/auth/dismiss" },

  /* Streams - streams.ts. Two paths from the same registered route: a non-numeric ID trips the parseInt guard (400); a numeric ID that doesn't match any active
   * stream trips the registry lookup (404). Both are deterministic in the harness because no streams are active at boot.
   */
  { body: {}, expectedField: "error", expectedStatus: 400, method: "DELETE", registeredPath: "/streams/:id", requestPath: "/streams/not-a-number" },
  { body: {}, expectedField: "error", expectedStatus: 404, method: "DELETE", registeredPath: "/streams/:id", requestPath: "/streams/999999" },

  /* GET-side validation envelopes - read endpoints whose query-parameter validation paths use the envelope helpers. The rich-payload form of sendValidationError
   * (`{ error, validTags?, validFields?, validDirections? }`, etc.) is part of the canonical envelope contract, so GET-side rejection paths participate
   * in the drift sweep on equal footing with mutating endpoints.
   */

  /* Playlist - playlist.ts. Four paths from the same registered route, each tripping a different validation rejection: an unknown service tag (hits
   * the playlist's service parse), an unknown user tag (hits parseTagFilter), an invalid sort field (hits VALID_SORT_FIELDS), an invalid sort
   * direction (hits VALID_SORT_DIRECTIONS). Each carries a different diagnostic extension field on the rich-payload envelope (validTags, validFields,
   * validDirections), but the sweep does not assert those fields - the matching assertion below verifies only the envelope marker (success: false) and the
   * simple-vs-form variant (an `error` string with `errors` absent). What these entries assert is that every rejection path still ships a conforming top-level
   * error envelope.
   */
  { expectedField: "error", expectedStatus: 400, method: "GET", registeredPath: "/playlist", requestPath: "/playlist?service=nonexistent-service-tag-foo" },
  { expectedField: "error", expectedStatus: 400, method: "GET", registeredPath: "/playlist", requestPath: "/playlist?tag=nonexistent-user-tag-foo" },
  { expectedField: "error", expectedStatus: 400, method: "GET", registeredPath: "/playlist", requestPath: "/playlist?sort=not-a-sort-field" },
  { expectedField: "error", expectedStatus: 400, method: "GET", registeredPath: "/playlist", requestPath: "/playlist?direction=sideways" },

  /* Profiles export - config/services.ts. The "Profile key is required" rejection fires when ?profile= is absent from the query string. This is the simplest
   * deterministic 400 path on this endpoint. The "No valid profile keys provided" path (?profile=, with only commas/whitespace) is structurally identical and
   * adds nothing to drift detection - one entry per registered path is sufficient to assert the envelope contract.
   */
  { expectedField: "error", expectedStatus: 400, method: "GET", registeredPath: "/config/profiles/export", requestPath: "/config/profiles/export" },

  /* Services - services.ts. Unknown service slug trips sendNotFoundError. Deterministic in the harness because no provider exists
   * at the synthetic slug.
   */
  { expectedField: "error", expectedStatus: 404, method: "GET", registeredPath: "/services/:slug/channels",
    requestPath: "/services/nonexistent-provider-slug/channels" }
];

/* Registered endpoints whose envelope shape is excluded from the sweep, with reasoning. The drift-check expects every registered endpoint (GET / POST / PUT /
 * PATCH / DELETE) to be in either ENDPOINT_SPECS or this list, so excluding an endpoint here is a deliberate maintenance decision documented inline.
 */
interface ExclusionSpec {

  method: string;
  reason: string;
  registeredPath: string;
}

const EXCLUDED_ENDPOINTS: readonly ExclusionSpec[] = [

  // No validation: just sets a boolean flag, accepts any body.
  { method: "POST", reason: "No body validation. Always succeeds with { success: true }.", registeredPath: "/config/channels/setup-completed" },
  { method: "POST", reason: "No body validation. Always succeeds with { success: true }.", registeredPath: "/config/channels/services-prompt-closed" },
  { method: "POST", reason: "No body validation. Always succeeds with { success: true }.", registeredPath: "/config/channels/reset-sources" },

  // No body validation - signals end of test mode.
  { method: "POST", reason: "No body validation. Always succeeds.", registeredPath: "/config/profiles/test/done" },

  // No body validation - calls endLoginMode and reports success regardless of input.
  { method: "POST", reason: "No body validation. Always succeeds.", registeredPath: "/auth/done" },

  /* Redirect-only response. POST /debug accepts a form submission and responds with HTTP 303 to /debug; there is no JSON envelope to assert. The endpoint is
   * intentionally outside the JSON envelope contract because it is a server-rendered form handler, not an API.
   */
  { method: "POST", reason: "Redirects 303 to /debug (server-rendered form handler). No JSON envelope to assert.", registeredPath: "/debug" },

  /* Manual version check has no validation rejection path - it always invokes checkForUpdates and reports the result. The success envelope is exercised by
   * the dedicated success-shape test below; there is no 4xx path to sweep.
   */
  { method: "POST", reason: "No body validation. Always succeeds.", registeredPath: "/version/check" },

  /* The 4xx path requires `info.upgradeable === false`, which depends on environment-detected install method (file path under node_modules / Cellar / Docker
   * marker). The integration harness does not inject a DetectionContext into the route handler, so the 4xx vs success branch cannot be deterministically
   * controlled from a test. Including this in the sweep would either spuriously pass (when the env detects a non-upgradeable install) or actually invoke
   * `npm install -g prismcast@latest` (when the env detects an upgradeable install). Excluded until the route accepts an injectable detector.
   */
  { method: "POST", reason: "4xx path depends on environmental install-method detection. Requires production refactor to inject detector for deterministic test.",
    registeredPath: "/upgrade" },

  /* GET-side exclusions - read endpoints with no validation rejection path or with exception-only error envelopes that require environmental fault injection.
   * Each entry carries a one-line rationale; the bulk of the GET surface is data responses, streaming, server-rendered HTML, and static assets, so the
   * envelope contract simply does not apply. Exception-only paths (e.g., /logs's filesystem-failure 500) are asserted by the sendErrorResponse rich-payload unit
   * tests at src/routes/config/http/envelope.test.ts; integration coverage would require a production refactor to inject the failure deterministically.
   */
  { method: "GET", reason: "Static asset response. No JSON envelope to assert.", registeredPath: "/favicon.svg" },
  { method: "GET", reason: "Static asset response. No JSON envelope to assert.", registeredPath: "/favicon.png" },
  { method: "GET", reason: "Static asset response. No JSON envelope to assert.", registeredPath: "/logo.png" },
  { method: "GET", reason: "Static asset response. No JSON envelope to assert.", registeredPath: "/logo.svg" },
  { method: "GET", reason: "Static asset response. No JSON envelope to assert.", registeredPath: "/favicon.ico" },
  { method: "GET", reason: "Static asset response. No JSON envelope to assert.", registeredPath: "/apple-touch-icon-120x120.png" },
  { method: "GET", reason: "Static asset response. No JSON envelope to assert.", registeredPath: "/apple-touch-icon-152x152.png" },
  { method: "GET", reason: "Static asset response. No JSON envelope to assert.", registeredPath: "/apple-touch-icon-167x167.png" },
  { method: "GET", reason: "Static asset response. No JSON envelope to assert.", registeredPath: "/apple-touch-icon-180x180.png" },
  { method: "GET", reason: "Static asset response. No JSON envelope to assert.", registeredPath: "/icons/favicon.ico" },
  { method: "GET", reason: "Static asset response. No JSON envelope to assert.", registeredPath: "/icons/apple-touch-icon-120x120.png" },
  { method: "GET", reason: "Static asset response. No JSON envelope to assert.", registeredPath: "/icons/apple-touch-icon-152x152.png" },
  { method: "GET", reason: "Static asset response. No JSON envelope to assert.", registeredPath: "/icons/apple-touch-icon-167x167.png" },
  { method: "GET", reason: "Static asset response. No JSON envelope to assert.", registeredPath: "/icons/apple-touch-icon-180x180.png" },
  { method: "GET", reason: "Static asset response. No JSON envelope to assert.", registeredPath: "/icons/favicon-192x192.png" },
  { method: "GET", reason: "Static asset response. No JSON envelope to assert.", registeredPath: "/icons/favicon-512x512.png" },
  { method: "GET", reason: "Static asset response. No JSON envelope to assert.", registeredPath: "/icons/icon-maskable-192x192.png" },
  { method: "GET", reason: "Static asset response. No JSON envelope to assert.", registeredPath: "/icons/icon-maskable-512x512.png" },
  { method: "GET", reason: "Static asset response. No JSON envelope to assert.", registeredPath: "/icons/icon-maskable.svg" },
  { method: "GET", reason: "Static asset response. No JSON envelope to assert.", registeredPath: "/manifest.webmanifest" },
  { method: "GET", reason: "Static asset response. No JSON envelope to assert.", registeredPath: "/static/:token/*path" },
  { method: "GET", reason: "Static asset response. No JSON envelope to assert.", registeredPath: "/styles/:version/:name.css" },
  { method: "GET", reason: "Read-only data response (channel listing). No validation rejection path.", registeredPath: "/channels" },
  { method: "GET", reason: "Server-rendered HTML page (debug log configuration). No JSON envelope.", registeredPath: "/debug" },
  { method: "GET", reason: "Health check. No validation rejection path.", registeredPath: "/health" },
  { method: "GET", reason: "HLS playlist response (manifest content). Streaming endpoint, not an API.", registeredPath: "/hls/:name/stream.m3u8" },
  { method: "GET", reason: "HLS playlist response (video manifest). Streaming endpoint, not an API.", registeredPath: "/hls/:name/video.m3u8" },
  { method: "GET", reason: "HLS playlist response (audio manifest). Streaming endpoint, not an API.", registeredPath: "/hls/:name/audio.m3u8" },
  { method: "GET", reason: "HLS segment response. Streaming endpoint, not an API.", registeredPath: "/hls/:name/:segment" },
  { method: "GET",
    reason: "Read-only data response (success path); 500 path requires fs fault injection. Envelope shape asserted by sendErrorResponse rich-payload unit tests.",
    registeredPath: "/logs" },
  { method: "GET", reason: "Server-Sent Events stream. Long-lived connection, no JSON envelope.", registeredPath: "/logs/stream" },
  { method: "GET", reason: "MPEG-TS streaming response. Streaming endpoint, not an API.", registeredPath: "/stream/:name" },
  { method: "GET", reason: "Read-only data response (active stream listing). No validation rejection path.", registeredPath: "/streams" },
  { method: "GET", reason: "Server-Sent Events stream (status). No JSON envelope.", registeredPath: "/streams/status" },
  { method: "GET", reason: "Ad-hoc URL streaming. Streaming endpoint, not an API.", registeredPath: "/play" },
  { method: "GET", reason: "Preroll fMP4 init segment. Streaming endpoint, not an API.", registeredPath: "/preroll/:codec/:surface/:cadence/:level/:pass/init.mp4" },
  { method: "GET", reason: "Preroll fMP4 segment. Streaming endpoint, not an API.", registeredPath: "/preroll/:codec/:surface/:cadence/:level/:pass/:segment" },
  { method: "GET", reason: "Read-only data response (login mode status). No validation rejection path.", registeredPath: "/auth/status" },
  { method: "GET",
    reason: "500 catch only (no validation rejection). Envelope shape asserted by sendErrorResponse caught-exception unit tests; success path returns data.",
    registeredPath: "/upgrade/info" },
  { method: "GET", reason: "Read-only data response (profile listing). No validation rejection path.", registeredPath: "/config/profiles" },
  { method: "GET",
    reason: "500 catch only (no validation rejection). Envelope shape asserted by sendErrorResponse caught-exception unit tests; success path returns export JSON.",
    registeredPath: "/config/export" },
  { method: "GET", reason: "Read-only export response (channels JSON download). No validation rejection path.", registeredPath: "/config/channels/export" },
  { method: "GET", reason: "Read-only data response (the Services panel). No validation rejection path.", registeredPath: "/config/services-panel" },
  { method: "GET", reason: "Read-only data response (tag vocabulary). No validation rejection path.", registeredPath: "/config/tags" },
  { method: "GET", reason: "Read-only data response (changelog markdown). No validation rejection path.", registeredPath: "/version/changelog" },
  { method: "GET", reason: "Server-rendered HTML page (landing page). No JSON envelope.", registeredPath: "/" },

  /* CDP proxy discovery endpoints. These speak the Chrome DevTools Protocol's JSON wire shape (https://chromedevtools.github.io/devtools-protocol/), not the
   * PrismCast HTTP error envelope - their consumers (chrome://inspect, puppeteer.connect, chrome-remote-interface) parse fixed CDP-defined fields like
   * `webSocketDebuggerUrl` and `Browser`. Each returns 404 (no body) when the cdp debug category is disabled and the upstream CDP-shaped JSON otherwise; in
   * neither case does the PrismCast validation envelope apply.
   */
  { method: "GET", reason: "Chrome DevTools Protocol discovery (CDP-shaped JSON or 404). Not a PrismCast-envelope endpoint.", registeredPath: "/cdp/json" },
  { method: "GET", reason: "Chrome DevTools Protocol discovery (alias of /cdp/json). Not a PrismCast-envelope endpoint.", registeredPath: "/cdp/json/list" },
  { method: "GET", reason: "Chrome DevTools Protocol version (CDP-shaped JSON or 404). Not a PrismCast-envelope endpoint.", registeredPath: "/cdp/json/version" }
];

/**
 * Walks the booted app's router stack and returns every route registered under setupRoutes(). The shape `app.router.stack[i].route.methods` is the standard
 * Express surface; `app.router` is the public accessor in Express 5 (it was the `app._router` private field in older Express). This suite is the only
 * stack-walk consumer in the codebase - the unit suites (services.test.ts, settings.test.ts) introspect route registrations through the makeExpressStub
 * recorder, a different mechanism, not through the real router stack.
 *
 * No path-prefix filter and no method filter: the sweep covers the entire endpoint surface (GET + mutating) so envelope-shape drift in any future top-level
 * route file (alongside auth.ts, streams.ts, upgrade.ts, etc.) is caught the same way as drift inside /config/*. GET endpoints with validation envelopes
 * (playlist.ts, config/profiles/export, services/:slug/channels) are first-class participants in the drift sweep alongside mutating endpoints.
 * @param app - The booted Express application.
 * @returns Array of `${METHOD} ${path}` strings for every route on the app.
 */
function enumerateRoutes(app: Express): string[] {

  const stack = (app as unknown as {

    router?: { stack?: { route?: { methods: Record<string, boolean>; path: string } }[] };
  }).router?.stack ?? [];

  const result: string[] = [];

  for(const layer of stack) {

    const route = layer.route;

    if(!route) {

      continue;
    }

    for(const method of Object.keys(route.methods)) {

      if((method === "get") || (method === "post") || (method === "put") || (method === "patch") || (method === "delete")) {

        result.push(method.toUpperCase() + " " + route.path);
      }
    }
  }

  return result;
}

describe("HTTP error envelope - drift check across every registered endpoint", () => {

  test("every registered endpoint is either in ENDPOINT_SPECS or in EXCLUDED_ENDPOINTS", async () => {

    /* SSOT assertion: the runtime route stack is authoritative for "what endpoints exist." This test asserts the test fixture (ENDPOINT_SPECS + EXCLUDED_ENDPOINTS)
     * is a complete enumeration of registered routes across the entire app (mutating endpoints AND read-side endpoints). A new endpoint added to production
     * without a matching test entry fails this assertion loud, before any sweep test runs - the maintainer must decide explicitly whether to add it to
     * ENDPOINT_SPECS (sweep its envelope) or to EXCLUDED_ENDPOINTS (with a reason). Either choice is fine; the drift check catches accidental omissions.
     *
     * Both sides of the comparison (test fixture + production registry) are sources of truth; they must agree.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { app } = await bootApp(ctx);

    const registeredRoutes = new Set(enumerateRoutes(app));
    const specRoutes = new Set(ENDPOINT_SPECS.map((spec) => spec.method + " " + spec.registeredPath));
    const excludedRoutes = new Set(EXCLUDED_ENDPOINTS.map((spec) => spec.method.toUpperCase() + " " + spec.registeredPath));

    // Every registered route must be covered by exactly one of the two lists.
    const uncovered = [...registeredRoutes].filter((route) => !specRoutes.has(route) && !excludedRoutes.has(route)).toSorted();

    assert.deepEqual(uncovered, [],
      "every registered route must be either in ENDPOINT_SPECS or in EXCLUDED_ENDPOINTS - " +
      "uncovered routes mean a new endpoint shipped without an envelope-shape decision");

    // Every spec entry must correspond to a registered route - a stale entry surfaces as a registration mismatch.
    const stale = [...specRoutes].filter((route) => !registeredRoutes.has(route)).toSorted();

    assert.deepEqual(stale, [],
      "every entry in ENDPOINT_SPECS must correspond to a registered route - stale entries indicate the test fixture references a removed endpoint");

    const staleExclusions = [...excludedRoutes].filter((route) => !registeredRoutes.has(route)).toSorted();

    assert.deepEqual(staleExclusions, [],
      "every entry in EXCLUDED_ENDPOINTS must correspond to a registered route - stale exclusions indicate a removed endpoint that is still being excluded");
  });
});

describe("HTTP error envelope - parameterized sweep across every endpoint with a validation envelope", () => {

  // One sub-test per spec. Each sub-test hits the endpoint with the malformed body or query and asserts the response shape conforms to the documented envelope.
  for(const spec of ENDPOINT_SPECS) {

    test(spec.method + " " + spec.requestPath + " returns the documented error envelope", async () => {

      /* The sweep assertion: every endpoint that ships a 4xx response must use the documented envelope shape. The contract per envelope.ts:
       *   - Top-level errors: `{ error: string, ...extensions, success: false }` (extensions are the rich-payload form for endpoints with diagnostic context)
       *   - Form-level errors: `{ errors: Record<string, string>, success: false }`
       *
       * Every entry in ENDPOINT_SPECS declares its expected expectedField (which envelope variant) and expectedStatus (which 4xx code). A regression that
       * shipped a different shape - missing success: false, raw text body, wrong field name - fails the matching assertion.
       */
      await using ctx = await createIntegrationContext();

      await initializePersistence(ctx);

      const { urlFor } = await bootApp(ctx);

      // GET requests cannot carry a body; for them the validation rejection is driven by the request path's query string. For mutating methods, the malformed
      // body is the trigger and we attach the JSON content-type. Splitting the fetch options keeps each shape minimal and avoids fetch's "GET with body" reject.
      const fetchOptions: RequestInit = (spec.method === "GET") ?
        { method: spec.method } :
        { body: JSON.stringify(spec.body), headers: { "Content-Type": "application/json" }, method: spec.method };
      const response = await fetch(urlFor(spec.requestPath), fetchOptions);

      assert.equal(response.status, spec.expectedStatus,
        spec.method + " " + spec.requestPath + " status: expected " + String(spec.expectedStatus) + ", got " + String(response.status) +
        "; body: " + (await response.clone().text()).slice(0, 200));

      const body = await response.json() as Record<string, unknown>;

      assert.equal(body["success"], false,
        spec.method + " " + spec.requestPath + " envelope: success must be false on error responses");

      if(spec.expectedField === "error") {

        assert.equal(typeof body["error"], "string",
          spec.method + " " + spec.requestPath + " envelope: error field must be a string");
        assert.equal(body["errors"], undefined,
          spec.method + " " + spec.requestPath + " envelope: errors field must be absent for top-level error responses");
      } else {

        assert.equal(typeof body["errors"], "object",
          spec.method + " " + spec.requestPath + " envelope: errors field must be an object map");
        assert.notEqual(body["errors"], null,
          spec.method + " " + spec.requestPath + " envelope: errors field must not be null");
        assert.equal(body["error"], undefined,
          spec.method + " " + spec.requestPath + " envelope: error field must be absent for form-error responses");
      }
    });
  }
});

describe("HTTP success envelope - representative success response", () => {

  test("a successful POST follows the sendSuccess shape: { success: true, message?, ... }", async () => {

    /* The success-path counterpart to the error sweep above. Every successful response must carry success: true and conform to the SuccessPayload shape
     * documented in envelope.ts. We pick POST /config/tags as the representative endpoint - it has minimal precondition (just a valid tag name) and goes
     * through sendSuccess with the tags bundle attached. A regression that dropped the success: true flag, or that flipped the shape to a raw `{ tag: ... }`
     * body, fails this assertion.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const response = await fetch(urlFor("/config/tags"), {

      body: JSON.stringify({ tag: "envelope-success-test" }),
      headers: { "Content-Type": "application/json" },
      method: "POST"
    });

    assert.equal(response.status, 200, "successful tag create must return 200; body: " + (await response.clone().text()).slice(0, 200));

    const body = await response.json() as Record<string, unknown>;

    assert.equal(body["success"], true, "success envelope: success must be true on successful responses");
    assert.equal(body["error"], undefined, "success envelope: error field must be absent on success");
    assert.equal(body["errors"], undefined, "success envelope: errors field must be absent on success");
  });
});

/**
 * Reads a response a row sent raw as its status beside its parsed body. The body is read as text before it is parsed, so an answer that is not JSON fails
 * naming the status and the body's opening rather than with a bare parse error that hides the status the row would have asserted.
 * @param response - The response to read.
 * @returns The status and the parsed body.
 */
async function readEnvelope(response: Response): Promise<{ body: Record<string, unknown>; status: number }> {

  const text = await response.text();

  try {

    return { body: JSON.parse(text) as Record<string, unknown>, status: response.status };
  } catch {

    throw new Error("The answer with status " + String(response.status) + " is not JSON, opening \"" + text.slice(0, 200) + "\".");
  }
}

/* A request the router or the body parsers refuse never reaches a route, so the error handling the request pipeline closes with answers it, at the client
 * error's own status in the error envelope. The harness boots through the production pipeline, so these rows read the pipeline's own answers, and the last
 * row builds the production app through the boot's own step, so an app that stopped taking requests through the pipeline fails there.
 */
describe("HTTP error envelope - a request the router or the body parsers refuse", () => {

  test("a body that is not valid JSON answers 400 with its sentence", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);
    const answer = await readEnvelope(await fetch(urlFor("/config/tags"), { body: "{ \"tag\": ", headers: { "Content-Type": "application/json" }, method: "POST" }));

    assert.equal(answer.status, 400, "broken JSON is the client's error");
    assert.deepEqual(answer.body, { error: "The request body is not valid JSON.", success: false });
  });

  test("a body just over 10 MB answers 413 with its sentence", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    // The parsers read 10 MB as 10 times 1024 times 1024 bytes, so one byte more is the smallest body they refuse for its size. The body is valid JSON, so the
    // size alone refuses it.
    const size = (10 * 1024 * 1024) + 1;
    const opening = "{\"padding\":\"";
    const closing = "\"}";
    const payload = opening + "x".repeat(size - opening.length - closing.length) + closing;

    assert.equal(Buffer.byteLength(payload), size, "precondition: the body is one byte over the limit");

    const answer = await readEnvelope(await fetch(urlFor("/config/channels/import"), { body: payload, headers: { "Content-Type": "application/json" },
      method: "POST" }));

    assert.equal(answer.status, 413, "a body over the limit is too large");
    assert.deepEqual(answer.body, { error: "The request body is too large.", success: false });
  });

  test("a route parameter that cannot be decoded answers 400 with the could-not-read sentence", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    // %E0%A4%A is a truncated percent-encoding, so the router's decode of the :key parameter throws a URIError it marks with status 400.
    const answer = await readEnvelope(await fetch(urlFor("/config/channels/%E0%A4%A"), { body: "{}", headers: { "Content-Type": "application/json" },
      method: "PUT" }));

    assert.equal(answer.status, 400, "an undecodable parameter is the client's error");
    assert.deepEqual(answer.body, { error: "The request could not be read.", success: false });
  });

  test("the production app answers a body that is not valid JSON with 400 and its sentence", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    // The production app as the boot builds it, listening on an OS-assigned port and closed through the context's cleanup.
    const server = defaultBootServicesDeps.buildApp().listen(0, "127.0.0.1");

    await once(server, "listening");

    ctx.registerCleanup(async () => {

      await closeServer(server);
    });

    const { port } = server.address() as AddressInfo;
    const answer = await readEnvelope(await fetch("http://127.0.0.1:" + String(port) + "/config/tags", { body: "{ \"tag\": ",
      headers: { "Content-Type": "application/json" }, method: "POST" }));

    assert.equal(answer.status, 400, "broken JSON is the client's error in production as in the harness");
    assert.deepEqual(answer.body, { error: "The request body is not valid JSON.", success: false });
  });
});

describe("HTTP request bodies - a body up to the limit is read", () => {

  test("an M3U import over 100 KB is read and handled", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const booted = await bootApp(ctx);

    // The parsers' own default refuses a body over 100 KB, so the playlist is built past that size from entries that each import as a channel of its own, and
    // the answer's imported count reads that the route handled the whole of it.
    const entryCount = 600;
    const entries = Array.from({ length: entryCount }, (_entry, index) => "#EXTINF:-1,Large Import " + String(index + 1) + "\nhttps://example.com/large-import/" +
      String(index + 1) + "/" + "x".repeat(150) + "/index.m3u8");
    const body = { content: [ "#EXTM3U", ...entries ].join("\n") };

    assert.ok(Buffer.byteLength(JSON.stringify(body)) > (100 * 1024), "precondition: the body is over the parsers' default limit");

    const answer = await postJson(booted, "/config/channels/import-m3u", body);

    assert.equal(answer.status, 200, "the import is read; error: " + String(answer.body["error"]));
    assert.equal(answer.body["imported"], entryCount, "every entry in the playlist is imported");
  });
});

/**
 * Sends a request chunked, so it declares no length, with the chunk given as its one chunk. With none given, no chunk is written and its body is zero bytes,
 * a framing fetch does not send. It goes out through node:http with its Transfer-Encoding header set, and its answer comes back as a fetch Response, so
 * readEnvelope reads it as it reads every other answer.
 * @param options - The request's one chunk, when it carries one, its content type, its method and the URL it goes to.
 * @returns The answer.
 */
async function sendChunked({ chunk, contentType, method, url }: { chunk?: string; contentType: string; method: string; url: string }): Promise<Response> {

  const { promise, reject, resolve } = Promise.withResolvers<IncomingMessage>();
  const sent = request(url, { headers: { "Content-Type": contentType, "Transfer-Encoding": "chunked" }, method }, resolve);

  sent.on("error", reject);
  sent.end(chunk);

  const answer = await promise;

  return new Response(await streamToText(answer), { status: answer.statusCode });
}

/**
 * One registered route that reads a request body: its method, the path Express recorded for the drift check, and the concrete path the row requests.
 */
interface BodyRoute {

  method: "PATCH" | "POST" | "PUT";
  registeredPath: string;
  requestPath: string;
}

/* Every registered route that reads a request body, each of which takes it through the request body reader as its handler's first statement. A request with
 * no body must reach none of them as a command, because an empty object is a valid one to the imports and the bulk routes, so each is sent no body bare, with
 * no content type, which leaves the body unparsed, and under the JSON content type, with a length of zero and again chunked with no chunk. The JSON parser
 * makes an empty object of a zero-byte body however it is framed, and only the record the parsers keep of a zero-byte read tells it from an explicit one, so
 * the sends under the JSON content type read that the record is kept whatever framing the request carries.
 */
const BODY_ROUTES: readonly BodyRoute[] = [

  // Channel CRUD - crud.ts.
  { method: "POST", registeredPath: "/config/channels", requestPath: "/config/channels" },
  { method: "PUT", registeredPath: "/config/channels/:key", requestPath: "/config/channels/test-key" },
  { method: "PATCH", registeredPath: "/config/channels/:key", requestPath: "/config/channels/test-key" },

  // Channel bulk - bulk.ts.
  { method: "POST", registeredPath: "/config/channels/auto-number", requestPath: "/config/channels/auto-number" },
  { method: "POST", registeredPath: "/config/channels/hdhr-bulk", requestPath: "/config/channels/hdhr-bulk" },
  { method: "POST", registeredPath: "/config/channels/bulk-tags", requestPath: "/config/channels/bulk-tags" },

  // Channel prefs and predefined - prefs.ts and predefined.ts.
  { method: "POST", registeredPath: "/config/channels/display-prefs", requestPath: "/config/channels/display-prefs" },
  { method: "POST", registeredPath: "/config/channels/toggle-predefined", requestPath: "/config/channels/toggle-predefined" },
  { method: "POST", registeredPath: "/config/channels/bulk-toggle-predefined", requestPath: "/config/channels/bulk-toggle-predefined" },
  { method: "POST", registeredPath: "/config/channels/restore-predefined", requestPath: "/config/channels/restore-predefined" },

  // Channel restore - restore.ts.
  { method: "POST", registeredPath: "/config/channels/restore", requestPath: "/config/channels/restore" },

  // Channel service - service.ts.
  { method: "POST", registeredPath: "/config/channels/restore-sources", requestPath: "/config/channels/restore-sources" },
  { method: "PUT", registeredPath: "/config/channels/:key/sources", requestPath: "/config/channels/test-key/sources" },
  { method: "POST", registeredPath: "/config/service-order", requestPath: "/config/service-order" },
  { method: "POST", registeredPath: "/config/automatic-ranking", requestPath: "/config/automatic-ranking" },
  { method: "POST", registeredPath: "/config/service-anchors", requestPath: "/config/service-anchors" },
  { method: "POST", registeredPath: "/config/automatic-login", requestPath: "/config/automatic-login" },

  // Tags, browse and import - tags.ts, browse.ts and importExport.ts.
  { method: "POST", registeredPath: "/config/tags", requestPath: "/config/tags" },
  { method: "POST", registeredPath: "/config/tags/restore", requestPath: "/config/tags/restore" },
  { method: "POST", registeredPath: "/config/tags/rename", requestPath: "/config/tags/rename" },
  { method: "POST", registeredPath: "/config/channels/modify", requestPath: "/config/channels/modify" },
  { method: "POST", registeredPath: "/config/channels/import-m3u", requestPath: "/config/channels/import-m3u" },
  { method: "POST", registeredPath: "/config/channels/import", requestPath: "/config/channels/import" },

  // Profiles - config/services.ts.
  { method: "POST", registeredPath: "/config/profiles", requestPath: "/config/profiles" },
  { method: "POST", registeredPath: "/config/profiles/import", requestPath: "/config/profiles/import" },
  { method: "POST", registeredPath: "/config/profiles/restore", requestPath: "/config/profiles/restore" },
  { method: "POST", registeredPath: "/config/profiles/test", requestPath: "/config/profiles/test" },
  { method: "POST", registeredPath: "/config/profiles/test/check", requestPath: "/config/profiles/test/check" },

  // Settings - settings.ts.
  { method: "POST", registeredPath: "/config", requestPath: "/config" },
  { method: "POST", registeredPath: "/config/import", requestPath: "/config/import" },

  // Auth and debug - auth.ts and debug.ts.
  { method: "POST", registeredPath: "/auth/login", requestPath: "/auth/login" },
  { method: "POST", registeredPath: "/auth/dismiss", requestPath: "/auth/dismiss" },
  { method: "POST", registeredPath: "/debug", requestPath: "/debug" }
];

// Every registered POST, PUT or PATCH route that reads no request body, so a request with none is no refusal there.
const READS_NO_BODY: readonly Omit<BodyRoute, "requestPath">[] = [

  { method: "POST", registeredPath: "/config/channels/:key/revert" },
  { method: "POST", registeredPath: "/config/channels/setup-completed" },
  { method: "POST", registeredPath: "/config/channels/services-prompt-closed" },
  { method: "POST", registeredPath: "/config/channels/reset-sources" },
  { method: "POST", registeredPath: "/config/restart-now" },
  { method: "POST", registeredPath: "/config/profiles/test/done" },
  { method: "POST", registeredPath: "/auth/done" },
  { method: "POST", registeredPath: "/version/check" },
  { method: "POST", registeredPath: "/upgrade" }
];

describe("HTTP error envelope - a request with no body at a route that reads one", () => {

  test("every registered POST, PUT and PATCH route is in exactly one of BODY_ROUTES and READS_NO_BODY", async () => {

    // The router stack is authoritative for which routes exist, as in the drift check above, so a new route that reads a body cannot ship without a no-body row.
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { app } = await bootApp(ctx);

    const registered = new Set(enumerateRoutes(app).filter((route) => [ "PATCH ", "POST ", "PUT " ].some((method) => route.startsWith(method))));
    const reading = new Set(BODY_ROUTES.map((route) => route.method + " " + route.registeredPath));
    const notReading = new Set(READS_NO_BODY.map((route) => route.method + " " + route.registeredPath));

    assert.deepEqual([...registered].filter((route) => !reading.has(route) && !notReading.has(route)).toSorted(), [],
      "every registered POST, PUT and PATCH route is listed as reading a body or as reading none");
    assert.deepEqual([...reading].filter((route) => notReading.has(route)).toSorted(), [], "no route is listed as reading a body and as reading none");
    assert.deepEqual([ ...reading, ...notReading ].filter((route) => !registered.has(route)).toSorted(), [], "every listed route is registered");
  });

  for(const route of BODY_ROUTES) {

    test(route.method + " " + route.requestPath + " answers a request with no body, however it is sent, with 400 and the reader's sentence",
      async () => {

        await using ctx = await createIntegrationContext();

        await initializePersistence(ctx);

        const { urlFor } = await bootApp(ctx);

        // The sends are independent refusals of one booted app, so they go out together and each answer is read once every send has settled.
        const sent = await Promise.all([

          fetch(urlFor(route.requestPath), { method: route.method }),
          fetch(urlFor(route.requestPath), { headers: { "Content-Type": "application/json" }, method: route.method }),
          sendChunked({ contentType: "application/json", method: route.method, url: urlFor(route.requestPath) })
        ]);
        const [ bare, underJson, chunked ] = await Promise.all(sent.map(readEnvelope));

        for(const [ shape, answer ] of [ [ "with no content type", bare ], [ "under the JSON content type", underJson ],
          [ "chunked with no chunk under the JSON content type", chunked ] ] as const) {

          assert.deepEqual(answer, { body: { error: "A JSON request body is required.", success: false }, status: 400 },
            "no body " + shape + " is refused with 400 and the reader's sentence");
        }
      });
  }

  test("POST /debug answers a body chunked with no chunk under the urlencoded content type with 400 and the reader's sentence", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    // The urlencoded parser, which reads the debug page's form post, makes an empty object of zero bytes as the JSON parser does, so it keeps the same record.
    const answer = await readEnvelope(await sendChunked({ contentType: "application/x-www-form-urlencoded", method: "POST", url: urlFor("/debug") }));

    assert.deepEqual(answer, { body: { error: "A JSON request body is required.", success: false }, status: 400 });
  });

  test("POST /config/channels/auto-number answers a zero-byte body under a content type no parser reads with 400 and the reader's sentence", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    // No parser reads text/plain, so the request reaches the reader with no parsed body at all, and the reader refuses it with no record to read.
    const answer = await readEnvelope(await fetch(urlFor("/config/channels/auto-number"), { body: "", headers: { "Content-Type": "text/plain" },
      method: "POST" }));

    assert.deepEqual(answer, { body: { error: "A JSON request body is required.", success: false }, status: 400 });
  });

  test("PUT /config/channels/test-key answers an explicit empty object sent chunked as it answers one with its length declared", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    /* An explicit empty object is a body however it is framed, so it reaches the handler, which answers it with its own validation envelope, as the route's
     * ENDPOINT_SPECS row reads it. No header tells it sent chunked from a chunked request with no chunk, so a record taken from the framing rather than from the
     * bytes the parser read would refuse it here with the reader's sentence.
     */
    const declared = await readEnvelope(await fetch(urlFor("/config/channels/test-key"), { body: "{}", headers: { "Content-Type": "application/json" },
      method: "PUT" }));
    const chunked = await readEnvelope(await sendChunked({ chunk: "{}", contentType: "application/json", method: "PUT", url: urlFor("/config/channels/test-key") }));

    assert.equal(declared.status, 400, "the handler refuses an empty object");
    assert.equal(declared.body["success"], false, "the answer is the error envelope");
    assert.equal(typeof declared.body["errors"], "object", "the answer carries the handler's field errors");
    assert.notEqual(declared.body["errors"], null, "the answer carries the handler's field errors");
    assert.equal(declared.body["error"], undefined, "the answer is the handler's own, not the reader's sentence");
    assert.deepEqual(chunked, declared, "an explicit empty object sent chunked is answered as one with its length declared");
  });
});
