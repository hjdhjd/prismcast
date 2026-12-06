/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * api-reference.test.ts: The API Reference held against the routes the app registers. Its table of documented routes and its list of internal routes together
 * name every route the booted app registers, each in one of them, and name no route the app does not register, so a route added with no decision on its
 * documentation fails here, and so does a documented row whose route is gone.
 */

import { INTERNAL_ROUTES, apiRoutes } from "../../../src/routes/root/help/apiReference.ts";
import { bootApp, createIntegrationContext, initializePersistence, registeredRoutes } from "../../helpers/integration.helpers.ts";
import { describe, test } from "node:test";
import assert from "node:assert/strict";

describe("the API Reference against the registered routes", () => {

  test("every route the app registers is a documented row's or an internal route, in one list alone, and each list names only registered routes", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { app } = await bootApp(ctx);
    const registered = new Set(registeredRoutes(app));

    // A documented row names the route that serves it, which rows can share, as the segment rows share the one segment route.
    const documented = new Set(apiRoutes().map((route) => route.method + " " + (route.served ?? route.path)));
    const internal = new Set(INTERNAL_ROUTES.map((route) => route.method + " " + route.path));

    assert.deepEqual([...registered].filter((route) => !documented.has(route) && !internal.has(route)).toSorted(), [],
      "each registered route is documented or named internal");
    assert.deepEqual([...documented].filter((route) => internal.has(route)).toSorted(), [], "no documented route is named internal");
    assert.deepEqual([ ...documented, ...internal ].filter((route) => !registered.has(route)).toSorted(), [], "and each names a route the app registers");
  });
});
