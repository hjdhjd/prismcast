/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * marks.ts: The rules of the components layer for the marks and badges, a changed field's dot, the status chip, a health state's dot and a service's icon, and
 * the disclosure chevron a surface draws.
 */

import { BADGE_VARIANTS, MODIFIED_DOT_CLASS, SERVICE_DISPLAY, SERVICE_ICON_CLASSES, SERVICE_ICON_TILE_CLASS, STATUS_CHIP_KINDS } from "../../kit/components.shared.ts";
import { HEALTH_ATTRIBUTE, STREAM_HEALTH_COLORS } from "../../kit/theme.shared.ts";

/**
 * The disclosure chevron's declarations, for a rule that draws one on an element or a pseudo-element of its own: a small box drawn by its right and lower borders
 * in the current color, turned to point right, its turn eased. The rule adds the chevron's color and its place.
 */
export const CHEVRON = "width: 6px; height: 6px; border: solid; border-width: 0 2px 2px 0; transform: rotate(-45deg); transition: transform 0.2s;";

/**
 * The declaration that turns a disclosure chevron to point down while its disclosure stands open.
 */
export const CHEVRON_OPEN = "transform: rotate(45deg);";

/**
 * Generates the rules of the badges, a changed field's dot, the status chip, a health state's dot and a service's icon.
 * @returns CSS rules as a string.
 */
export function generateMarkStyles(): string {

  return [

    /* A badge is a small mark at the mark step, bold on its variant's fill with no border, which a badge that takes a press, a button, would otherwise draw. Each
     * variant's colors come from one rule mapped over BADGE_VARIANTS, so a variant added to the tuple gets its rule here and owes its background and text tokens in
     * the theme. The flag keeps the compact uppercase label the stream table and the browse view draw, and the tag is the pill every tag surface draws, each shape
     * following the base rule it overrides at equal specificity.
     */
    ".badge { display: inline-block; padding: 2px 7px; border: none; border-radius: var(--radius-sm); font-size: var(--type-mark); font-weight: 700; " +
      "letter-spacing: 0.02em; white-space: nowrap; }",
    ...BADGE_VARIANTS.map((variant) => ".badge-" + variant + " { background: var(--badge-" + variant + "-bg); color: var(--badge-" + variant + "-text); }"),
    ".badge-flag { padding: 1px 5px; letter-spacing: 0.5px; text-transform: uppercase; }",
    ".badge-tag { margin: 1px 2px; padding: 2px 9px; border-radius: var(--radius-pill); font-size: var(--type-hint); font-weight: 400; letter-spacing: normal; }",

    // A field changed from its default carries a dot in the accent before its label, in the settings form and the channel forms alike.
    "." + MODIFIED_DOT_CLASS + " { display: inline-block; flex: none; width: 8px; height: 8px; margin-right: 6px; border-radius: 50%; " +
      "background: var(--interactive-primary); vertical-align: middle; }",

    // A status chip says a state in a pill at the hint step: the neutral kind on the quiet fill, and each colored kind on its status family's fill.
    ".status-chip { display: inline-block; padding: 1px 8px; border-radius: var(--radius-pill); background: var(--surface-quiet); color: var(--text-secondary); " +
      "font-size: var(--type-hint); font-weight: 600; white-space: nowrap; }",
    ...STATUS_CHIP_KINDS.map((kind) => ".status-chip-" + kind + " { background: var(--status-" + kind + "-bg); color: var(--status-" + kind + "-text); }"),

    // A status dot takes the color of the health state it names, one rule for each state the status stream sends, and a dot naming a state with no rule, the
    // page's own Connecting among them, draws in the muted color.
    ".status-dot { margin-right: 4px; color: var(--text-muted); }",
    ...Object.entries(STREAM_HEALTH_COLORS).map(([ health, color ]) => ".status-dot[" + HEALTH_ATTRIBUTE + "=\"" + health + "\"] { color: " + color + "; }"),

    // A service's icon beside its name, the two centered on one another whatever the icon's height.
    "." + SERVICE_DISPLAY.className + " { display: inline-flex; align-items: center; gap: 6px; }",

    // A service's icon at the standard size, which a provider card and a Sources cell draw, and at the small size, which a login row and a stream's source draw. A
    // surface that draws it at another size, the Services link and the service list among them, says so in a rule of its own.
    "." + SERVICE_ICON_CLASSES.regular.icon + " { flex-shrink: 0; width: 20px; height: 20px; border-radius: var(--radius-sm); object-fit: contain; }",
    "." + SERVICE_ICON_CLASSES.small.icon + " { flex-shrink: 0; width: 14px; height: 14px; margin-right: 4px; border-radius: var(--radius-sm); object-fit: contain; " +
      "vertical-align: middle; }",

    // The tile an icon-alone service shows where no icon can: the name's initial in the standard icon's box, its border inside that box, outlined so it reads as
    // an icon in a run of them.
    "." + SERVICE_ICON_TILE_CLASS + " { display: inline-flex; flex-shrink: 0; align-items: center; justify-content: center; box-sizing: border-box; width: 20px; " +
      "height: 20px; border: 1px solid var(--border-default); border-radius: var(--radius-sm); background: var(--surface-elevated); color: var(--text-secondary); " +
      "font-size: var(--type-mark); font-weight: 700; letter-spacing: 0.2px; }"
  ].join("\n");
}
