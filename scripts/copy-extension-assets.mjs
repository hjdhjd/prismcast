/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * copy-extension-assets.mjs: The build step that places the capture extension's manifest and page beside the scripts the extension's own compile emits.
 *
 * Chrome loads the extension from dist/capture/extension, and TypeScript emits only the compiled scripts there, so the files Chrome reads as written come across
 * from the source directory. The source and the destination resolve from this file's own location, so the step lands in the same place whichever directory the
 * build runs from.
 */
import { copyFileSync } from "node:fs";

// The extension's files Chrome reads as written, which no compile emits.
const ASSETS = [ "manifest.json", "offscreen.html" ];

const source = new URL("../src/capture/extension/", import.meta.url);
const destination = new URL("../dist/capture/extension/", import.meta.url);

for(const asset of ASSETS) {

  copyFileSync(new URL(asset, source), new URL(asset, destination));
}
