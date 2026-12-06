/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * protective-headers.test.ts: HTTP-level integration coverage for where the protective headers stand. The route list registers the routes a player or a DVR
 * fetches, then the middleware that writes the headers, then every other route, so a page's answer carries them and a stream's never does. The rows read the
 * booted app's own router layer by layer, so a route added later is read too, hold every layer that is no route to the place the request pipeline registers it
 * in, ask every GET route registered after the middleware for its answer, and read a stream's answers and Express's own answer to an unmatched route.
 *
 * No row sends a request of any other method, since several of those routes upgrade, restart or open a login on any request. Express runs the middleware ahead of
 * every route registered after it, whatever the route's method, so a route's place in the router is its proof. The server's own outbound fetch is refused inside
 * each row that asks every GET route, so a route that reads the npm registry or the changelog reaches no other machine.
 */

import type { BootedApp, IntegrationContext } from "../../helpers/integration.helpers.ts";
import { PROTECTIVE_HEADERS, writeProtectiveHeaders } from "../../../src/routes/http/protectiveHeaders.ts";
import { bootApp, createIntegrationContext, initializePersistence } from "../../helpers/integration.helpers.ts";
import { describe, test } from "node:test";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { setStaticRoot, staticUrl } from "../../../src/routes/endpoints/static.ts";
import type { Express } from "express";
import assert from "node:assert/strict";
import express from "express";
import { handleClientRequestError } from "../../../src/routes/config/http/envelope.ts";
import { handleRequestError } from "../../../src/utils/index.ts";
import { installRequestPipeline } from "../../../src/routes/http/requestPipeline.ts";
import os from "node:os";
import path from "node:path";
import { setupHLSRoutes } from "../../../src/routes/endpoints/hls.ts";
import { setupMpegTsRoutes } from "../../../src/routes/endpoints/mpegts.ts";
import { setupPlayEndpoint } from "../../../src/routes/endpoints/play.ts";
import { setupPlaylistEndpoint } from "../../../src/routes/endpoints/playlist.ts";
import { setupPrerollRoutes } from "../../../src/streaming/packaging/preroll.ts";

// The module the static route serves from each row's scratch tree, by its path under the tree.
const PROBE_MODULE = "webui/probe.js";

// The text a GET route's path parameters are filled with, which names no channel, service, profile or file the app holds.
const PLACEHOLDER = "placeholder";

// The routes asked at an address of their own rather than with placeholders: the static route at the probe module's, and the stylesheet route at the address of
// the sheet the landing page names.
const STATIC_ROUTE = "/static/:token/*path";
const STYLESHEET_ROUTE = "/styles/:version/:name.css";

/**
 * One layer of an Express router as its stack holds it: the function it runs, that function's name, and the route it serves when it is a route's layer.
 */
interface RouterLayer {

  readonly handle: unknown;
  readonly name: string;
  readonly route?: { readonly methods: Readonly<Record<string, boolean>>; readonly path: string };
}

/**
 * One GET route's answer: the route as the router records it, the answer's headers and its status.
 */
interface RouteAnswer {

  readonly headers: Headers;
  readonly route: string;
  readonly status: number;
}

/**
 * Reads an application's router stack, the router's public accessor, layer by layer in the order the application registered them.
 * @param app - The application.
 * @returns The layers.
 */
function layersOf(app: Express): readonly RouterLayer[] {

  return (app as unknown as { router: { stack: readonly RouterLayer[] } }).router.stack;
}

/**
 * Reads the routes a run of layers serves, as "<METHOD> <path>" for each method of each route, with the path the router records.
 * @param layers - The layers.
 * @returns The routes, in the layers' order.
 */
function routesOf(layers: readonly RouterLayer[]): string[] {

  return layers.flatMap(({ route }) => route ? Object.keys(route.methods).map((method) => method.toUpperCase() + " " + route.path) : []);
}

/**
 * Reads the routes the setups of the routes a player or a DVR fetches register on an Express application of their own, so no list of those routes is kept here.
 * @returns The routes.
 */
function playerRoutes(): string[] {

  const app = express();

  setupHLSRoutes(app);
  setupMpegTsRoutes(app);
  setupPlayEndpoint(app);
  setupPlaylistEndpoint(app);
  setupPrerollRoutes(app);

  return routesOf(layersOf(app));
}

// The middleware that is one function of its module, the protective headers' and the error handlers', which the row compares by identity.
const SHARED_MIDDLEWARE: ReadonlySet<unknown> = new Set([ handleClientRequestError, handleRequestError, writeProtectiveHeaders ]);

/**
 * Reads the layers of a run that are no route, in their order, each as the row compares it: a middleware that is one function of its module as that function,
 * and a body parser, which the pipeline makes anew for each application, by its name.
 * @param layers - The layers.
 * @returns The middleware, in the layers' order.
 */
function middlewareOf(layers: readonly RouterLayer[]): unknown[] {

  return layers.filter(({ route }) => !route).map(({ handle, name }) => SHARED_MIDDLEWARE.has(handle) ? handle : name);
}

/**
 * Reads the middleware the request pipeline registers around a setup that installs the protective middleware alone, its body parsers ahead of it and its error
 * handling after it, from an application of the pipeline's own, in the order the pipeline registers them.
 * @returns The middleware, as middlewareOf reads it.
 */
function pipelineMiddleware(): unknown[] {

  const app = express();

  installRequestPipeline(app, (each) => {

    each.use(writeProtectiveHeaders);
  });

  return middlewareOf(layersOf(app));
}

/**
 * Boots a row: the stores hydrated, the static route pointed at a scratch tree holding one module, as the static route's own suite points it, and the routes
 * listening. The route's default tree comes back and the scratch tree goes once the row's listener has closed.
 * @param ctx - The row's integration context.
 * @returns The booted app, and the address the static route serves the probe module at.
 */
async function boot(ctx: IntegrationContext): Promise<{ app: BootedApp; module: string }> {

  const tree = await mkdtemp(path.join(os.tmpdir(), "prismcast-headers-static-"));

  ctx.registerCleanup(async () => {

    setStaticRoot();
    await rm(tree, { force: true, recursive: true });
  });

  await mkdir(path.join(tree, path.dirname(PROBE_MODULE)), { recursive: true });
  await writeFile(path.join(tree, PROBE_MODULE), "export {};\n");
  setStaticRoot(tree);
  await initializePersistence(ctx);

  return { app: await bootApp(ctx), module: await staticUrl(PROBE_MODULE) };
}

/**
 * Refuses every request the process's fetch makes to any origin but the booted app's, as the server's own reads of the npm registry and of the changelog make,
 * so no row reaches another machine, while the row's own requests reach the app. Disposal puts back the fetch the refusal was installed over.
 * @param app - The booted app.
 * @returns The refusal, which the row binds with `using`.
 */
function refuseOutboundFetch(app: BootedApp): Disposable {

  const origin = new URL(app.urlFor("/")).origin;
  const passThrough = globalThis.fetch;

  globalThis.fetch = async (input: Request | URL | string, init?: RequestInit): Promise<Response> => {

    const target = new URL((input instanceof Request) ? input.url : input);

    if(target.origin !== origin) {

      throw new TypeError("The row refuses the server's request to " + target.origin + ".");
    }

    return passThrough(input, init);
  };

  return {

    [Symbol.dispose](): void {

      globalThis.fetch = passThrough;
    }
  };
}

/**
 * Asks every GET route registered after the middleware for its answer. Each path parameter is filled with a placeholder, but for the static route, which is
 * asked for the probe module, and the stylesheet route, which is asked for the sheet at the address the landing page names. An event stream is read to its
 * headers and ended, and every other answer is read whole.
 * @param app - The booted app.
 * @param module - The address the static route serves the probe module at.
 * @returns Each route's answer, in the router's order.
 */
async function askEveryPageRoute(app: BootedApp, module: string): Promise<RouteAnswer[]> {

  const layers = layersOf(app.app);
  const after = layers.slice(layers.findIndex(({ handle }) => handle === writeProtectiveHeaders) + 1);
  const landing = await (await fetch(app.urlFor("/"))).text();
  const addresses = new Map([ [ STATIC_ROUTE, module ], [ STYLESHEET_ROUTE, /<link rel="stylesheet" href="([^"]+)">/.exec(landing)?.[1] ?? "" ] ]);
  const answers: RouteAnswer[] = [];

  for(const { route } of after) {

    if(route?.methods["get"] !== true) {

      continue;
    }

    const controller = new AbortController();

    /* eslint-disable no-await-in-loop -- Each route is asked in turn, so an event stream is ended before the next request opens. */
    const response = await fetch(app.urlFor(addresses.get(route.path) ?? route.path.replaceAll(/[:*][A-Za-z_$][\w$]*/g, PLACEHOLDER)), { signal: controller.signal });

    if(response.headers.get("content-type")?.startsWith("text/event-stream")) {

      controller.abort();
    } else {

      await response.arrayBuffer();
    }
    /* eslint-enable no-await-in-loop */

    answers.push({ headers: response.headers, route: route.path, status: response.status });
  }

  return answers;
}

describe("the protective headers' place in the route list", () => {

  test("the router splits at the protective headers' middleware, the routes a player or a DVR fetches standing ahead of it and every other route after it, and " +
    "every GET route after it answers with the protective headers", async () => {

    await using ctx = await createIntegrationContext();
    const { app, module } = await boot(ctx);

    using _refused = refuseOutboundFetch(app);

    const layers = layersOf(app.app);
    const split = layers.findIndex(({ handle }) => handle === writeProtectiveHeaders);

    assert.equal(layers.filter(({ handle }) => handle === writeProtectiveHeaders).length, 1, "the router holds the middleware's layer once");
    assert.deepEqual(middlewareOf(layers), pipelineMiddleware(), "every other layer is a route or a middleware of the request pipeline in the place the pipeline " +
      "registers it, so no router mounted apart and no middleware under a pipeline middleware's name in another place goes unread");
    assert.deepEqual(routesOf(layers.slice(0, split)).toSorted(), playerRoutes().toSorted(), "the routes ahead of the middleware are the routes a player or a DVR " +
      "fetches");
    assert.ok(routesOf(layers.slice(split + 1)).length > routesOf(layers.slice(0, split)).length, "precondition: every other route stands after the middleware");

    const answers = await askEveryPageRoute(app, module);
    const policy = answers.find(({ route }) => route === "/")?.headers.get("content-security-policy") ?? "";
    const directives = new Map(policy.split(";").map((directive) => directive.trim().split(/\s+/)).map(([ name = "", ...sources ]) => [ name, sources ]));

    assert.deepEqual(answers.filter(({ headers }) => Object.entries(PROTECTIVE_HEADERS).some(([ name, value ]) => headers.get(name) !== value))
      .map(({ route }) => route), [], "every GET route after the middleware answers with the protective headers");
    assert.deepEqual(answers.filter(({ route }) => [ STATIC_ROUTE, STYLESHEET_ROUTE ].includes(route)).map(({ headers, route, status }) => ({ route, status,
      type: headers.get("content-type") })), [
      { route: STATIC_ROUTE, status: 200, type: "text/javascript; charset=utf-8" },
      { route: STYLESHEET_ROUTE, status: 200, type: "text/css; charset=utf-8" }
    ], "the module and the stylesheet were each asked for at a real address");
    assert.deepEqual({ default: directives.get("default-src"), frames: directives.get("frame-ancestors"), scripts: directives.get("script-src"),
      styles: directives.get("style-src") }, { default: ["'none'"], frames: ["'none'"], scripts: ["'self'"], styles: ["'self'"] },
    "the policy admits the page's own scripts and styles alone, refuses every framing and refuses whatever it does not name");
    assert.ok(!policy.includes("unsafe-"), "the policy admits nothing unsafe: " + policy);
  });

  test("a stream route's answer, a playlist's refusal and the playlist route's answer, carries none of the protective headers, and no answer of any route names " +
    "Express", async () => {

    await using ctx = await createIntegrationContext();
    const { app, module } = await boot(ctx);

    using _refused = refuseOutboundFetch(app);

    const streams = await Promise.all([ "/hls/no-such-channel/stream.m3u8", "/playlist" ].map(async (route): Promise<RouteAnswer> => {

      const response = await fetch(app.urlFor(route));

      await response.arrayBuffer();

      return { headers: response.headers, route, status: response.status };
    }));

    assert.deepEqual(streams.map(({ headers, route, status }) => ({ protective: Object.keys(PROTECTIVE_HEADERS).filter((name) => headers.has(name)), route, status })), [
      { protective: [], route: "/hls/no-such-channel/stream.m3u8", status: 404 },
      { protective: [], route: "/playlist", status: 200 }
    ], "a player receives none of a page's headers");

    const answers = [ ...streams, ...await askEveryPageRoute(app, module) ];

    assert.deepEqual(answers.filter(({ headers }) => headers.has("x-powered-by")).map(({ route }) => route), [], "no answer names the server's software");
  });

  test("Express's own answer to an unmatched route keeps its stricter default-src 'none' with nosniff and carries the referrer policy", async () => {

    await using ctx = await createIntegrationContext();
    const { app } = await boot(ctx);
    const response = await fetch(app.urlFor("/no-such-route"));

    await response.arrayBuffer();

    assert.deepEqual({ policy: response.headers.get("content-security-policy"), referrer: response.headers.get("referrer-policy"),
      sniffing: response.headers.get("x-content-type-options"), status: response.status }, { policy: "default-src 'none'",
      referrer: PROTECTIVE_HEADERS["Referrer-Policy"], sniffing: "nosniff", status: 404 }, "an unmatched route's answer refuses everything and leaks no referrer");
  });
});
