/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * assets.ts: Static asset routes for PrismCast.
 */
import type { Express, Request, Response } from "express";
import { dirname, join } from "node:path";
import type { Nullable } from "../types/index.ts";
import { fileURLToPath } from "node:url";
import { readFile } from "node:fs/promises";

/* This module serves the static assets the pages and the browsers ask for: the logo, the favicons, the Apple touch icons, and the installable app's icons and web
 * manifest. Each route maps a fixed path to a fixed file under the project root, so no part of a request's path ever reaches the filesystem. Each asset is read
 * from the project root directory on first request and cached in memory for efficient serving of subsequent requests.
 *
 * Every answer carries Cache-Control: no-cache, so a browser revalidates its copy on each load against the ETag Express sends: an asset that changed reaches the
 * page on its next load, and one that did not answers 304 with no body.
 */

/**
 * One static asset route: the file under the project root it reads, the URL path it serves the file on, and the Content-Type it answers with.
 */
interface AssetRoute {

  readonly file: string;
  readonly route: string;
  readonly type: string;
}

// The Content-Type of each kind of asset file.
const ICO = "image/x-icon";
const PNG = "image/png";
const SVG = "image/svg+xml";

/**
 * The Apple touch icon sizes. Each icon is served at the site root, where the page wrapper links it and where Safari asks for it on its own, and under /icons/
 * with the brand's other app icons.
 */
export const APPLE_TOUCH_SIZES: readonly string[] = [ "120x120", "152x152", "167x167", "180x180" ];

// The brand's app icons in the icons folder, each served under /icons/ at its own name: the favicon, the Apple touch icons, and the installable app's icons the
// web manifest lists.
const APP_ICONS: readonly { readonly file: string; readonly type: string }[] = [

  { file: "favicon.ico", type: ICO },
  ...APPLE_TOUCH_SIZES.map((size) => ({ file: "apple-touch-icon-" + size + ".png", type: PNG })),
  { file: "favicon-192x192.png", type: PNG },
  { file: "favicon-512x512.png", type: PNG },
  { file: "icon-maskable-192x192.png", type: PNG },
  { file: "icon-maskable-512x512.png", type: PNG },
  { file: "icon-maskable.svg", type: SVG }
];

// Every asset route. The logo and the scalable and small favicons read the brand's files at the project root, the site root's favicon and Apple touch icons read
// the icons folder's, and the web manifest is served at the site root, where the page links it and from where its icons' paths are absolute.
const ASSET_ROUTES: readonly AssetRoute[] = [

  { file: "prismcast.svg", route: "/favicon.svg", type: SVG },
  { file: "prismcast-32.png", route: "/favicon.png", type: PNG },
  { file: "icons/favicon.ico", route: "/favicon.ico", type: ICO },
  { file: "prismcast.png", route: "/logo.png", type: PNG },
  { file: "prismcast.svg", route: "/logo.svg", type: SVG },
  ...APPLE_TOUCH_SIZES.map((size) => ({ file: "icons/apple-touch-icon-" + size + ".png", route: "/apple-touch-icon-" + size + ".png", type: PNG })),
  ...APP_ICONS.map(({ file, type }) => ({ file: "icons/" + file, route: "/icons/" + file, type })),
  { file: "icons/manifest.webmanifest", route: "/manifest.webmanifest", type: "application/manifest+json" }
];

// Cached asset data keyed by filename. Populated on first request and reused for subsequent requests, and shared by every route that reads the same file.
const assetCache = new Map<string, Nullable<Buffer>>();

// Resolve the project root directory (two levels up from src/routes/).
const projectRoot = join(dirname(fileURLToPath(import.meta.url)), "..", "..");

/**
 * Loads an asset file from the project root.
 * @param filename - The filename to load from the project root.
 * @returns The file contents as a Buffer, or null if the file could not be read.
 */
async function loadAsset(filename: string): Promise<Nullable<Buffer>> {

  try {

    return await readFile(join(projectRoot, filename));
  } catch(_error) {

    return null;
  }
}

/**
 * Registers a cached asset route. On first request, the asset is loaded from disk and cached; subsequent requests serve the cached copy.
 * @param app - The Express application.
 * @param asset - The route: the file it reads, the URL path it serves the file on, and its Content-Type.
 */
function registerAssetRoute(app: Express, { file, route, type }: AssetRoute): void {

  app.get(route, async (_req: Request, res: Response): Promise<void> => {

    if(!assetCache.has(file)) {

      // We cache the result of the very first load, including a null from a read failure. A failed load is therefore not retried and serves 404 until the process
      // restarts. This is acceptable because the served assets are committed to the repository and expected to always be present on disk.
      assetCache.set(file, await loadAsset(file));
    }

    const data = assetCache.get(file) ?? null;

    if(data) {

      res.setHeader("Content-Type", type);
      res.setHeader("Cache-Control", "no-cache");
      res.send(data);
    } else {

      res.status(404).send("Not found");
    }
  });
}

/**
 * Configures routes for serving static assets (the logo, the favicons, the app icons and the web manifest).
 * @param app - The Express application.
 */
export function setupAssetEndpoints(app: Express): void {

  for(const asset of ASSET_ROUTES) {

    registerAssetRoute(app, asset);
  }
}
