/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * debug.ts: Debug logging configuration endpoint for PrismCast.
 */

import { ACTIONS_CLASS, ACTION_APPLY, ACTION_DESELECT_ALL, ACTION_SELECT_ALL, ATTR_ACTION, ATTR_CATEGORY, ATTR_GROUP, FORM_ID, FORM_PATTERN_ID, LEAF_ID_PREFIX,
  PANE_CLASS, PATTERN_FIELD_ID, SECTION_ID_PREFIX } from "./debug.shared.ts";
import { DEBUG_CATEGORIES, LOG, escapeHtml, formatError, getCurrentPattern, html, initDebugFilter, isCategoryEnabled, joinMarkup, readTextField,
  serializeAttrs } from "../../utils/index.ts";
import type { DebugCategory, Markup } from "../../utils/index.ts";
import type { Express, Request, Response } from "express";
import { INDETERMINATE_ATTRIBUTE, checkboxState } from "../kit/components.shared.ts";
import { PAGE_ENTRIES, entryTags } from "./static.ts";
import { applyConfigurationChange, describeConfigurationOutcome } from "../config/settings/save.ts";
import type { CheckboxState } from "../kit/components.shared.ts";
import { ConfigurationRejectedError } from "../../config/settings/configuration.ts";
import { FileStoreRefusalError } from "../../config/persistence.ts";
import { generatePageWrapper } from "../kit/pageWrapper.ts";
import { getDebugEnv } from "../../config/paths.ts";
import { readRequestBody } from "../config/http/envelope.ts";
import { stylesheetAddress } from "./stylesheet.ts";

/* This module provides a hidden (undocumented) web page at /debug for runtime control of debug logging categories. Toggling a category enables or disables its
 * debug output immediately; the runtime filter is updated in place and the canonical form is persisted to config.json through the validated save every write to
 * the settings surface takes, so the change survives restarts.
 *
 * The page is laid out as a vertical stack of cards (".debug-section"), each holding one or more rows (".debug-row"). The row is the only visual primitive on
 * the page, and every variant - group header, grouped leaf, standalone leaf - emits the same DOM shape; the variants differ only in which named tracks of a
 * shared CSS Grid each cell occupies. ".debug-section" owns the grid template; ".debug-row" inherits the column tracks via subgrid, so the column geometry
 * exists in exactly one CSS rule and every row participates in the same coordinate system.
 *
 * The page's script is the page module src/webui/debug.ts, the page's entry, which the head names in one render-blocking <script type="module" src> at the
 * address the static route serves its compiled form under, after a preload link for each module of its graph. The identifier conventions (ids, id prefixes,
 * class names, data-attribute names, action values) live in debug.shared.ts, which this renderer and the page module each import, so renaming any of them is a
 * one-line change and the markup and the script stay in lockstep. A group toggle's tri-state rule and the marker of a toggle drawn partly checked are the ones the
 * channel table's toggles use, read from components.shared.ts. The page module handles every checkbox and button through delegated listeners, so the rendered
 * HTML carries no inline handlers and names no function of the script.
 */

// Types.

/**
 * A discriminated union describing one top-level entry on the /debug page. A "section" wraps one or more namespaced leaves under a shared prefix (e.g., the
 * "browser" section holds "browser:lifecycle" and "browser:video"). A "standalone" is a single namespaceless leaf (e.g., "cdp", "precache", "retry") rendered
 * as its own one-row card. The view model is built once per render from the flat DEBUG_CATEGORIES list; the renderer is an exhaustive switch over this union,
 * so the prefix-vs-standalone classification lives in exactly one place.
 */
type CategoryNode =
  { readonly kind: "section"; readonly leaves: readonly DebugCategory[]; readonly prefix: string } |
  { readonly kind: "standalone"; readonly leaf: DebugCategory };

/* The visual row shapes: "leaf" is the default (grouped child); "header" is the section's parent toggle; "standalone" is a namespaceless category
 * rendered as its own bold row. Variant-specific styling is applied via a CSS modifier class derived from this tag.
 */
type RowVariant = "header" | "leaf" | "standalone";

/**
 * A pure data description of one row on the page. The renderer takes this and produces the HTML; all escaping happens inside the renderer so callers pass raw
 * values. This is the single shape every row variant funnels through, which is what makes the named-track grid template on ".debug-section" the sole source of
 * truth for column alignment - there is no second markup path that could drift.
 */
interface RowSpec {

  readonly description: string;
  readonly inputAttrs: Record<string, string | boolean | undefined>;
  readonly inputId: string;
  readonly labelText: string;
  readonly variant: RowVariant;
}

// Helpers.

/**
 * Builds the view model from the flat DEBUG_CATEGORIES list. Categories with a colon are grouped under the substring preceding the colon; categories without
 * a colon become standalone leaves. The resulting list is sorted alphabetically by display key (section prefix for groups, category name for standalones) so
 * the page renders deterministically regardless of registry insertion order.
 * @returns Sorted array of top-level category nodes.
 */
function buildCategoryNodes(): readonly CategoryNode[] {

  const sections = new Map<string, DebugCategory[]>();
  const standalones: DebugCategory[] = [];

  for(const entry of DEBUG_CATEGORIES) {

    const colonIndex = entry.category.indexOf(":");

    if(colonIndex === -1) {

      standalones.push({ category: entry.category, description: entry.description });

      continue;
    }

    const prefix = entry.category.substring(0, colonIndex);
    let leaves = sections.get(prefix);

    if(!leaves) {

      leaves = [];
      sections.set(prefix, leaves);
    }

    leaves.push({ category: entry.category, description: entry.description });
  }

  const nodes: CategoryNode[] = [];

  for(const [ prefix, leaves ] of sections) {

    leaves.sort((a, b) => a.category.localeCompare(b.category));
    nodes.push({ kind: "section", leaves, prefix });
  }

  for(const leaf of standalones) {

    nodes.push({ kind: "standalone", leaf });
  }

  nodes.sort((a, b) => {

    const aKey = (a.kind === "section") ? a.prefix : a.leaf.category;
    const bKey = (b.kind === "section") ? b.prefix : b.leaf.category;

    return aKey.localeCompare(bKey);
  });

  return nodes;
}

/**
 * Emits one row of the page from a typed RowSpec. Every visual variant (group header, grouped leaf, standalone leaf) flows through this single template; the
 * variant's modifier class and per-cell content are all that change between calls. All HTML escaping happens here, so the variant builders pass raw values
 * and stay declarative.
 * @param spec - Row data description.
 * @returns The row HTML.
 */
function renderRow(spec: RowSpec): Markup {

  const variantSuffix = (spec.variant === "leaf") ? "" : html(" debug-row--", escapeHtml(spec.variant));
  const escapedId = escapeHtml(spec.inputId);

  return joinMarkup([

    html("<div class=\"debug-row", variantSuffix, "\">"),
    html("<input type=\"checkbox\" id=\"", escapedId, "\"", serializeAttrs(spec.inputAttrs), ">"),
    html("<label for=\"", escapedId, "\">", escapeHtml(spec.labelText), "</label>"),
    html("<span class=\"debug-row__desc\">", escapeHtml(spec.description), "</span>"),
    "</div>"

  ], "\n");
}

/**
 * Renders a section's parent-toggle header row. The checkbox toggles every leaf below it via the delegated change handler; its checked/indeterminate state
 * mirrors how many children are currently enabled.
 * @param prefix - The namespace prefix shared by the section's leaves (also the displayed label text).
 * @param state - The toggle's state, read from how many of the section's leaves are currently enabled by the one tri-state rule the page draws its toggles by.
 * @returns The header row HTML.
 */
function renderHeaderRow(prefix: string, { checked, indeterminate }: CheckboxState): Markup {

  return renderRow({

    description: "",
    inputAttrs: {

      // HTML5 boolean attribute form: emit the bare indeterminate marker (no value) when the row is partially checked, otherwise omit the attribute entirely.
      // The page module matches on presence, so the "true" literal lives in exactly zero places.
      [INDETERMINATE_ATTRIBUTE]: indeterminate,
      checked
    },
    inputId: SECTION_ID_PREFIX + prefix,
    labelText: prefix,
    variant: "header"
  });
}

/**
 * Renders a grouped leaf row inside a section. The leaf carries data-group so the delegated handler can route the change to the section's parent header at
 * "group-<prefix>".
 * @param prefix - The section prefix owning this leaf.
 * @param leaf - The leaf category to render.
 * @returns The leaf row HTML.
 */
function renderLeafRow(prefix: string, leaf: DebugCategory): Markup {

  return renderRow({

    description: leaf.description,
    inputAttrs: {

      [ATTR_CATEGORY]: leaf.category,
      [ATTR_GROUP]: prefix,
      checked: isCategoryEnabled(leaf.category)
    },
    inputId: LEAF_ID_PREFIX + leaf.category,
    labelText: leaf.category,
    variant: "leaf"
  });
}

/**
 * Renders a standalone (namespaceless) leaf row. Standalones have no parent group, so the row carries no data-group; the modifier class makes it visually
 * match a section header (bold, left-aligned at the section's edge) while the description still lands in the shared [desc] track, so it aligns with every
 * other description on the page.
 * @param leaf - The standalone leaf category to render.
 * @returns The standalone row HTML.
 */
function renderStandaloneRow(leaf: DebugCategory): Markup {

  return renderRow({

    description: leaf.description,
    inputAttrs: {

      [ATTR_CATEGORY]: leaf.category,
      checked: isCategoryEnabled(leaf.category)
    },
    inputId: LEAF_ID_PREFIX + leaf.category,
    labelText: leaf.category,
    variant: "standalone"
  });
}

/**
 * Generates the HTML body content for the debug page.
 * @returns HTML string for the page body.
 */
function generateDebugBody(): Markup {

  const currentPattern = getCurrentPattern();
  const nodes = buildCategoryNodes();
  const parts: Markup[] = [];

  parts.push(html("<div class=\"debug-container\">"));

  // Header.
  parts.push(html("<div class=\"debug-header\">"));
  parts.push(html("<h1>Debug Logging</h1>"));
  parts.push(html("<p>Select categories to enable debug output. Changes take effect when you click Apply and are saved across restarts.</p>"));
  parts.push(html("</div>"));

  // Environment variable override warning. When PRISMCAST_DEBUG is set, the env var takes precedence at startup. Changes from the UI are still saved to
  // config.json for when the env var is removed.
  const debugEnv = getDebugEnv();

  if(debugEnv) {

    parts.push(html("<div class=\"debug-env-warning warning\">"));
    parts.push(html("<strong>PRISMCAST_DEBUG environment variable is active:</strong> <code>", escapeHtml(debugEnv), "</code><br>"));
    parts.push(html("Changes below will be saved to config.json but the environment variable takes precedence at startup. "));
    parts.push(html("Remove PRISMCAST_DEBUG to use the saved filter."));
    parts.push(html("</div>"));
  }

  // Current status.
  parts.push(html("<div class=\"debug-status card\">"));
  parts.push(html("<div class=\"debug-status-label\">Current Filter</div>"));
  parts.push(currentPattern ? escapeHtml(currentPattern) : html("<em class=\"debug-status-empty\">No debug categories enabled.</em>"));
  parts.push(html("</div>"));

  // Action buttons. Each entry carries the semantic intent ("primary" vs. the default secondary visual treatment), the action identifier dispatched by the
  // delegated click listener on the ACTIONS_CLASS bar, and the display label. The "primary"-to-class-name mapping lives in exactly one place below, so changing
  // the CSS class scheme is a one-line edit rather than one per button. No inline onclick handlers, so the JS function names are not referenced from the HTML.
  const actionButtons: readonly { readonly action: string; readonly label: string; readonly primary?: boolean }[] = [

    { action: ACTION_APPLY, label: "Apply", primary: true },
    { action: ACTION_SELECT_ALL, label: "Select All" },
    { action: ACTION_DESELECT_ALL, label: "Deselect All" }
  ];

  parts.push(html("<div class=\"", ACTIONS_CLASS, "\">"));

  for(const button of actionButtons) {

    // Routed through serializeAttrs so the leading-space contract, HTML escaping, and conditional emission live in exactly one place - same shape the row
    // renderer uses below. Keys are listed in the source-name alphabetical order the project's sort-keys rule expects; serializeAttrs emits in insertion
    // order, so the rendered output mirrors that ordering and tests assert on attribute presence rather than positional layout.
    parts.push(html("<button", serializeAttrs({

      [ATTR_ACTION]: button.action,
      "class": button.primary ? "btn btn-primary" : "btn btn-secondary",
      type: "button"
    }), ">", escapeHtml(button.label), "</button>"));
  }

  parts.push(html("</div>"));

  // Raw pattern input.
  parts.push(html("<div class=\"debug-raw\">"));
  parts.push(html("<label for=\"", PATTERN_FIELD_ID, "\">PRISMCAST_DEBUG pattern</label>"));
  parts.push(html("<input type=\"text\" id=\"", PATTERN_FIELD_ID, "\" class=\"form-input\" value=\"", escapeHtml(currentPattern), "\""));
  parts.push(html(" placeholder=\"e.g. *,-streaming:ffmpeg or tuning:hulu,recovery\">"));
  parts.push(html("<div class=\"debug-raw-hint\">Comma-separated. Use * for all, prefix with - to exclude.</div>"));
  parts.push(html("</div>"));

  // Category sections. Every top-level CategoryNode produces one ".debug-section" card; sections expand into a header row plus one leaf row per child,
  // standalones into a single row. The renderer is an exhaustive switch over the discriminated union, so adding a new variant means adding a case here and
  // a small builder above - no branch in the HTML emission itself.
  parts.push(html("<div class=\"", PANE_CLASS, "\">"));

  for(const node of nodes) {

    parts.push(html("<section class=\"debug-section card\">"));

    switch(node.kind) {

      case "section": {

        const enabled = node.leaves.filter((leaf) => isCategoryEnabled(leaf.category)).length;

        parts.push(renderHeaderRow(node.prefix, checkboxState({ enabled, total: node.leaves.length })));

        for(const leaf of node.leaves) {

          parts.push(renderLeafRow(node.prefix, leaf));
        }

        break;
      }

      case "standalone": {

        parts.push(renderStandaloneRow(node.leaf));

        break;
      }
    }

    parts.push(html("</section>"));
  }

  parts.push(html("</div>"));

  // Hidden form for POST submission.
  parts.push(html("<form id=\"", FORM_ID, "\" method=\"POST\" action=\"/debug\" hidden>"));
  parts.push(html("<input type=\"hidden\" id=\"", FORM_PATTERN_ID, "\" name=\"pattern\" value=\"\">"));
  parts.push(html("</form>"));

  parts.push(html("</div>"));

  return joinMarkup(parts, "\n");
}

// Endpoint Setup.

/**
 * Configures the /debug endpoint on the Express application.
 * @param app - The Express application.
 */
export function setupDebugEndpoint(app: Express): void {

  // GET /debug - Renders the debug category management page, which runs the page module the static route serves.
  app.get("/debug", async (_req: Request, res: Response): Promise<void> => {

    const markup = generatePageWrapper("Debug Logging", stylesheetAddress("debug"), generateDebugBody(), await entryTags(PAGE_ENTRIES.debug));

    // The page revalidates on every load, so a browser never holds a copy naming page module addresses the server has stopped serving.
    res.setHeader("Content-Type", "text/html");
    res.setHeader("Cache-Control", "no-cache");
    res.send(markup);
  });

  // POST /debug - Applies a new debug filter pattern, saves it to config.json through the validated save, and redirects back to the page.
  app.post("/debug", async (req: Request, res: Response): Promise<void> => {

    const body = readRequestBody<Record<string, unknown>>(req, res);

    if(!body) {

      return;
    }

    const pattern = readTextField(body["pattern"]);
    const previousPattern = getCurrentPattern();

    // Apply the filter immediately at runtime. The page is a runtime control, so its primary effect lands first and stands whatever the save below answers.
    initDebugFilter(pattern);

    // Use the canonical form after parsing. initDebugFilter normalizes whitespace around commas, so "tuning:hulu, recovery" becomes "tuning:hulu,recovery".
    // Storing the normalized form ensures consistent comparisons at startup.
    const normalizedPattern = getCurrentPattern();

    LOG.info("Debug filter updated: \"%s\" -> \"%s\".", previousPattern, normalizedPattern);

    /* Persist through the validated save every writer of the settings surface takes. Its reconcile commits the pattern to CONFIG and re-applies it when no
     * launch source owns the filter, and a change the save picks up from the file - a hand-edited restart-class value, a live value a handler refuses - earns
     * the restart and the report a settings save would. The page's redirect has no response body to carry that outcome, so it is logged: the outcome sentence
     * at info, and each change a handler refused at warn with its reason, because a scheduled restart's sentence stands alone and would drop the refusals. A
     * save the validation or the store refuses leaves the runtime filter applied and unsaved, an expected outcome logged at warn, while any other failure is a
     * fault logged at error; the redirect answers whatever the save's outcome.
     */
    try {

      const outcome = await applyConfigurationChange("after a debug filter change", (config) => {

        config.logging ??= {};
        config.logging.debugFilter = normalizedPattern;
      });

      LOG.info(describeConfigurationOutcome(outcome));

      for(const rejection of outcome.apply.rejected) {

        LOG.warn("A settings handler refused %s in the debug filter save (%s).", rejection.change.path, rejection.reason);
      }
    } catch(error) {

      if((error instanceof FileStoreRefusalError) || (error instanceof ConfigurationRejectedError)) {

        LOG.warn("The debug filter is applied but was not persisted: %s.", formatError(error));
      } else {

        LOG.error("The debug filter is applied but was not persisted: %s.", formatError(error));
      }
    }

    res.redirect(303, "/debug");
  });
}
