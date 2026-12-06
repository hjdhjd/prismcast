/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sheets.ts: The composer of each page's stylesheet and the order of its cascade layers.
 */

import { createHash } from "node:crypto";
import { generateBarStyles } from "./pages/bar.ts";
import { generateBaseLayer } from "./base.ts";
import { generateBoxStyles } from "./components/boxes.ts";
import { generateButtonStyles } from "./components/buttons.ts";
import { generateCardStyles } from "./components/cards.ts";
import { generateChannelEditorStyles } from "./pages/channelEditor.ts";
import { generateChannelFormStyles } from "./pages/channelForms.ts";
import { generateChannelTableStyles } from "./pages/channelTable.ts";
import { generateConfigurationStyles } from "./pages/configuration.ts";
import { generateDebugPageStyles } from "./pages/debug.ts";
import { generateDialogStyles } from "./components/dialogs.ts";
import { generateDocumentationStyles } from "./pages/documentation.ts";
import { generateFieldStyles } from "./components/fields.ts";
import { generateFrameStyles } from "./frame.ts";
import { generateLogsStyles } from "./pages/logs.ts";
import { generateMarkStyles } from "./components/marks.ts";
import { generateMenuStyles } from "./components/menus.ts";
import { generateOverviewStyles } from "./pages/overview.ts";
import { generateRankedRowStyles } from "./components/rankedRows.ts";
import { generateSegmentedStyles } from "./components/segmented.ts";
import { generateServicesStyles } from "./pages/services.ts";
import { generateStateLayer } from "./state.ts";
import { generateStepStyles } from "./components/steps.ts";
import { generateThemeStyles } from "../kit/theme.ts";
import { generateToastStyles } from "./components/toasts.ts";

/* Each page's stylesheet is composed once, as this module loads with the server, from the theme's declarations and the rules the page draws with, and is held
 * with its version, a hash of the sheet's own text. A page names its sheet at an address carrying that version, so a changed rule moves the address, and the
 * stylesheet route answers from what this module holds, so no request composes a sheet.
 *
 * Every rule of a sheet stands in a cascade layer, and a later layer outranks an earlier one whatever their selectors, so the order below decides which rule
 * wins rather than each selector's weight or its place in the sheet: the theme's tokens, the page's base, the components, the pages' own surfaces, and last the
 * state that must beat every other rule.
 */

/**
 * The cascade layers, in the order they rank, each outranking every one before it.
 */
export const LAYERS = [ "theme", "base", "components", "pages", "state" ] as const;

/**
 * A cascade layer's name.
 */
export type Layer = (typeof LAYERS)[number];

/**
 * A composed stylesheet: its text and its version.
 */
export interface Sheet {

  // The sheet's text, as the stylesheet route serves it.
  readonly text: string;

  // A prefix of the hash of the sheet's text, in hexadecimal, as the static route's token is of its files.
  readonly version: string;
}

/**
 * Writes a sheet's rules into their layers: first the statement that names every layer in its rank, which fixes the order whatever the blocks after it hold, then
 * each layer's block that holds rules, in that same order.
 * @param rules - The rules of each layer, a layer holding none left out.
 * @returns The sheet's parts.
 */
export function layered(rules: Readonly<Partial<Record<Layer, readonly string[]>>>): string[] {

  return [ "@layer " + LAYERS.join(", ") + ";", ...LAYERS.flatMap((layer) => {

    const parts = rules[layer] ?? [];

    return (parts.length > 0) ? [ "@layer " + layer + " {", ...parts, "}" ] : [];
  }) ];
}

/**
 * Composes a sheet from its parts, joined one to a line in the order given, and hashes its text into its version.
 * @param parts - The sheet's parts, as layered writes them.
 * @returns The sheet.
 */
export function composeSheet(parts: readonly string[]): Sheet {

  const text = parts.join("\n");

  return { text, version: createHash("sha256").update(text).digest("hex").slice(0, 16) };
}

/* Each page's sheet takes the component families it draws with, and the landing page's takes its frame in the base layer and each surface's rules in the pages
 * layer, so a surface's rule that adjusts a component inside it outranks the component's own. The debug page draws its acts, its field, its boxes and its cards
 * as the shared components, under its own rules in the pages layer.
 */

/**
 * Every page's stylesheet, by the name its address carries.
 */
export const SHEETS = {

  debug: composeSheet(layered({ base: [generateBaseLayer()], components: [ generateButtonStyles(), generateFieldStyles(), generateBoxStyles(), generateCardStyles() ],
    pages: [generateDebugPageStyles()], state: [generateStateLayer()], theme: [generateThemeStyles()] })),
  landing: composeSheet(layered({ base: [ generateBaseLayer(), generateFrameStyles() ],
    components: [ generateButtonStyles(), generateFieldStyles(), generateBoxStyles(), generateSegmentedStyles(), generateMenuStyles(), generateMarkStyles(),
      generateCardStyles(), generateDialogStyles(), generateToastStyles(), generateStepStyles(), generateRankedRowStyles() ],
    pages: [ generateBarStyles(), generateChannelTableStyles(), generateChannelFormStyles(), generateChannelEditorStyles(), generateServicesStyles(),
      generateLogsStyles(), generateConfigurationStyles(), generateOverviewStyles(), generateDocumentationStyles() ],
    state: [generateStateLayer({ loadNotice: true })], theme: [generateThemeStyles()] }))
} as const satisfies Readonly<Record<string, Sheet>>;

/**
 * The name of a page's stylesheet.
 */
export type SheetName = keyof typeof SHEETS;
