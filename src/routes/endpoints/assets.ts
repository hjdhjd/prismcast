/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * assets.ts: Static asset routes for PrismCast, and the web manifest composed from the app icons they serve and the theme's page background.
 */

import type { Express, Request, Response } from "express";
import { PAGE_BACKGROUND_TOKEN, themeColorHex } from "../kit/theme.ts";
import { dirname, join } from "node:path";
import type { Nullable } from "../../types/index.ts";
import { fileURLToPath } from "node:url";
import { readFile } from "node:fs/promises";

/* This module serves the static assets the pages and the browsers ask for: the logo, the favicons, the Apple touch icons, and the installable app's icons and web
 * manifest. Each file route maps a fixed path to a fixed file under the project root, so no part of a request's path ever reaches the filesystem, and each file
 * is read from the project root directory on first request and cached in memory for efficient serving of subsequent requests.
 *
 * The web manifest is composed here rather than read from a file, once as the module loads: the app's identity, its theme and launch colors from the palette, and
 * the icons the app icon table marks for it, so the manifest names no icon a route does not serve and states no color the theme does not. A manifest states one
 * color for each field, so each color is the light mode's page background, and the page head's theme-color tags give an installed app's window the color of
 * the mode the page shows once the page loads.
 *
 * Every answer carries Cache-Control: no-cache, so a browser revalidates its copy on each load against the ETag Express sends: an asset that changed reaches the
 * page on its next load, and one that did not answers 304 with no body.
 */

/**
 * One static asset route: the URL path it serves on, the Content-Type it answers with, and what it serves, a file under the project root or bytes composed as the
 * module loads.
 */
type AssetRoute = { readonly route: string; readonly type: string } & ({ readonly file: string } | { readonly bytes: Buffer });

// The Content-Type of each kind of asset file.
const ICO = "image/x-icon";
const PNG = "image/png";
const SVG = "image/svg+xml";

/**
 * The Apple touch icon sizes. Each icon is served at the site root, where the page wrapper links it and where Safari asks for it on its own, and under /icons/
 * with the brand's other app icons.
 */
export const APPLE_TOUCH_SIZES: readonly string[] = [ "120x120", "152x152", "167x167", "180x180" ];

/**
 * One of the brand's app icons in the icons folder: its file and its Content-Type, and for an icon the web manifest lists, the sizes and the purpose the manifest
 * names it by.
 */
interface AppIcon {

  readonly file: string;
  readonly manifest?: { readonly purpose: "any" | "maskable"; readonly sizes: string };
  readonly type: string;
}

// The brand's app icons in the icons folder, each served under /icons/ at its own name: the favicon, the Apple touch icons, and the installable app's icons the
// web manifest lists.
const APP_ICONS: readonly AppIcon[] = [

  { file: "favicon.ico", type: ICO },
  ...APPLE_TOUCH_SIZES.map((size) => ({ file: "apple-touch-icon-" + size + ".png", type: PNG })),
  { file: "favicon-192x192.png", manifest: { purpose: "any", sizes: "192x192" }, type: PNG },
  { file: "favicon-512x512.png", manifest: { purpose: "any", sizes: "512x512" }, type: PNG },
  { file: "icon-maskable-192x192.png", manifest: { purpose: "maskable", sizes: "192x192" }, type: PNG },
  { file: "icon-maskable-512x512.png", manifest: { purpose: "maskable", sizes: "512x512" }, type: PNG },
  { file: "icon-maskable.svg", manifest: { purpose: "maskable", sizes: "any" }, type: SVG }
];

// The web manifest's Content-Type.
const MANIFEST_TYPE = "application/manifest+json";

// The web manifest's theme and launch color, the page background in light mode, since a manifest states one color for each field.
const MANIFEST_COLOR = themeColorHex(PAGE_BACKGROUND_TOKEN, "light");

// The web manifest, composed once into the bytes the route sends, so its answer's Content-Type stays exactly the manifest's, where Express extends the type of a
// string it sends with a charset.
const WEB_MANIFEST = Buffer.from(JSON.stringify({

  "background_color": MANIFEST_COLOR,
  "display": "standalone",
  "icons": APP_ICONS.flatMap(({ file, manifest, type }) => (manifest ? [{ purpose: manifest.purpose, sizes: manifest.sizes, src: "/icons/" + file, type }] : [])),
  "name": "PrismCast",
  "scope": "/",
  "short_name": "PrismCast",
  "start_url": "/",
  "theme_color": MANIFEST_COLOR
}));

// Every asset route. The logo and the scalable and small favicons read the brand's files at the project root, the site root's favicon and Apple touch icons read
// the icons folder's, and the composed web manifest is served at the site root, where the page links it and from where its icons' paths are absolute.
const ASSET_ROUTES: readonly AssetRoute[] = [

  { file: "prismcast.svg", route: "/favicon.svg", type: SVG },
  { file: "prismcast-32.png", route: "/favicon.png", type: PNG },
  { file: "icons/favicon.ico", route: "/favicon.ico", type: ICO },
  { file: "prismcast.png", route: "/logo.png", type: PNG },
  { file: "prismcast.svg", route: "/logo.svg", type: SVG },
  ...APPLE_TOUCH_SIZES.map((size) => ({ file: "icons/apple-touch-icon-" + size + ".png", route: "/apple-touch-icon-" + size + ".png", type: PNG })),
  ...APP_ICONS.map(({ file, type }) => ({ file: "icons/" + file, route: "/icons/" + file, type })),
  { bytes: WEB_MANIFEST, route: "/manifest.webmanifest", type: MANIFEST_TYPE }
];

// Cached asset data keyed by filename. Populated on first request and reused for subsequent requests, and shared by every route that reads the same file.
const assetCache = new Map<string, Nullable<Buffer>>();

// Resolve the project root directory (three levels up from src/routes/endpoints/).
const projectRoot = join(dirname(fileURLToPath(import.meta.url)), "..", "..", "..");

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
 * Registers an asset route. A file route loads its file from disk on the first request and caches it, so later requests serve the cached copy, and a composed
 * route serves its bytes. Every route answers through the same headers.
 * @param app - The Express application.
 * @param asset - The route: the URL path it serves on, its Content-Type, and the file it reads or the bytes it serves.
 */
function registerAssetRoute(app: Express, asset: AssetRoute): void {

  app.get(asset.route, async (_req: Request, res: Response): Promise<void> => {

    if(("file" in asset) && !assetCache.has(asset.file)) {

      // We cache the result of the very first load, including a null from a read failure. A failed load is therefore not retried and serves 404 until the process
      // restarts. This is acceptable because the served assets are committed to the repository and expected to always be present on disk.
      assetCache.set(asset.file, await loadAsset(asset.file));
    }

    const data = ("bytes" in asset) ? asset.bytes : (assetCache.get(asset.file) ?? null);

    if(data) {

      res.setHeader("Content-Type", asset.type);
      res.setHeader("Cache-Control", "no-cache");
      res.send(data);
    } else {

      res.status(404).send("Not found");
    }
  });
}

/**
 * Configures routes for serving static assets (the logo, the favicons, the app icons and the composed web manifest).
 * @param app - The Express application.
 */
export function setupAssetEndpoints(app: Express): void {

  for(const asset of ASSET_ROUTES) {

    registerAssetRoute(app, asset);
  }
}
