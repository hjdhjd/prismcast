/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * stylesheet.ts: The route for each page's stylesheet.
 */

import type { Sheet, SheetName } from "../styles/sheets.ts";
import type { Express } from "express";
import { IMMUTABLE } from "./static.ts";
import { SHEETS } from "../styles/sheets.ts";

/* Each page links its stylesheet at /styles/<version>/<name>.css, where the version is a hash of the sheet's text, so a changed rule moves the address the page
 * names, and the page itself is sent no-cache, so a browser reaches a changed sheet at its next load. The address stands outside the module files' /static/, so a
 * page whose module files are all refused still draws its load notice.
 *
 * The route answers the current sheet whatever version an address names. The current version's answer carries the long-lived policy the module files take, and
 * any other version's carries no-cache, so a browser holding a page from before an upgrade still draws, and never keeps the newer sheet under the older address.
 */

// Each sheet by the name its address carries.
const SHEETS_BY_NAME: ReadonlyMap<string, Sheet> = new Map(Object.entries(SHEETS));

/**
 * Composes the address a page links its stylesheet at, under the sheet's current version.
 * @param name - The sheet's name.
 * @returns The address, /styles/<version>/<name>.css.
 */
export function stylesheetAddress(name: SheetName): string {

  return "/styles/" + SHEETS[name].version + "/" + name + ".css";
}

/**
 * Registers the route that serves each page's stylesheet.
 * @param app - The Express application.
 */
export function setupStylesheetEndpoint(app: Express): void {

  // A known name answers its sheet under any version, and an unknown name answers 404.
  app.get("/styles/:version/:name.css", (req, res): void => {

    const sheet = SHEETS_BY_NAME.get(req.params.name);

    if(!sheet) {

      res.status(404).send("Not found");

      return;
    }

    res.setHeader("Content-Type", "text/css; charset=utf-8");
    res.setHeader("Cache-Control", (req.params.version === sheet.version) ? IMMUTABLE : "no-cache");
    res.send(sheet.text);
  });
}
