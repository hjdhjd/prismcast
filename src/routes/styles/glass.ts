/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * glass.ts: The glass the bars, the menus and the toasts draw, a translucent fill over the page blurred beneath it, and the opaque surface each draws in its
 * place under a preference for more contrast or for less transparency, and in a state its caller names whatever the preferences.
 */

/* The material is written once, here, and each surface's own module emits its answer inside its own cascade layer, because the surfaces stand in different
 * layers: a menu and a toast in the components layer, the bars in the pages layer. One shared rule would stand in one layer, where it would lose to the other
 * layer's own declarations for its surface or outrank them, which in each case leaves a declaration that never takes effect, a text the cascade suite refuses.
 * A floating surface's own rule states no background, blur or shadow, and the top bar's states only the sunken surface it draws at a phone's width, where it
 * takes no glass, so the answer here is the one place the material is drawn.
 */

// The fills the glass draws in: the regular fill of the phone's tab bar and the save bar, the denser fill of a menu and a toast, whose text must read over a busy
// page, and the top bar's own.
const FILLS = { bar: "--glass-fill-bar", dense: "--glass-fill-dense", regular: "--glass-fill" } as const;

// The page beneath a glass surface, blurred and its colors deepened, which every surface draws alike.
const BLUR = "blur(24px) saturate(185%)";

// The near shade that grounds a floating surface and the far one that lifts it, which its glass and its opaque surface share.
const FLOAT_SHADES = "0 2px 8px var(--shadow-float-near), 0 12px 34px var(--shadow-float-far)";

/**
 * The shadow an opaque floating surface draws: the hairline ringing its edge over the shades its glass draws too, which a panel drawn on the floating surface
 * with no glass of its own reads as well, so the two lift alike.
 */
export const OPAQUE_FLOAT_SHADOW = "0 0 0 1px var(--border-hairline), " + FLOAT_SHADES;

/* Each shape's edges, as the glass draws them and as the opaque surface does with its own background and no blur. A floating surface is ringed by the rim inside
 * its edge, the highlight inside its top edge and the edge line outside it, over its shades, and opaque by the hairline over the same shades. A bar docked to the
 * window's top draws its bottom border in the edge line, the rim inside it and a near shade beneath it, and opaque the hairline with no shade, so its border keeps
 * its width and the bar its height in its glass and opaque alike.
 */
const SHAPES = {

  docked: {

    glass: "border-bottom-color: var(--glass-edge); box-shadow: inset 0 -1px 0 var(--glass-rim), 0 8px 28px var(--shadow-float-near);",
    opaque: "background: var(--surface-sunken); backdrop-filter: none; border-bottom-color: var(--border-hairline); box-shadow: none;"
  },
  floating: {

    glass: "box-shadow: inset 0 0 0 1px var(--glass-rim), inset 0 1px 0 var(--glass-highlight), 0 0 0 0.5px var(--glass-edge), " + FLOAT_SHADES + ";",
    opaque: "background: var(--surface-overlay); backdrop-filter: none; box-shadow: " + OPAQUE_FLOAT_SHADOW + ";"
  }
} as const;

/* The condition the opaque surface stands under: a preference for more contrast, which every supported browser reports, or for less transparency, which only some
 * do. A browser that knows one preference and not the other still answers the condition, since the half it does not know reads as unknown, which the or passes
 * over when the other half holds, so Increase Contrast draws every surface opaque even where reduced transparency goes unreported.
 */
const OPAQUE = "@media ((prefers-contrast: more) or (prefers-reduced-transparency: reduce))";

/**
 * Answers a surface's glass: the rule that draws its material, then, where the caller names a state, the rule that draws it opaque in that state, then the rule
 * that draws it opaque under a preference for more contrast or for less transparency, which the surface's module emits in its own layer.
 * @param options - The surface.
 * @param options.fill - The fill the glass draws in: the regular one, the denser one a menu or a toast draws, or the top bar's.
 * @param options.opaqueFor - The selector of the surface in a state where it draws opaque whatever the preferences, none where it draws opaque under them alone.
 * @param options.selector - The selector of the surface.
 * @param options.shape - The surface's shape: floating over the page, ringed on every side, or docked to the window's top, edged along its foot.
 * @returns CSS rules as a string.
 */
export function glassRules({ fill, opaqueFor, selector, shape }: { readonly fill: keyof typeof FILLS; readonly opaqueFor?: string; readonly selector: string;
  readonly shape: keyof typeof SHAPES; }): string {

  const { glass, opaque } = SHAPES[shape];

  return [

    selector + " { background: var(" + FILLS[fill] + "); backdrop-filter: " + BLUR + "; " + glass + " }",
    ...((opaqueFor === undefined) ? [] : [opaqueFor + " { " + opaque + " }"]),
    OPAQUE + " { " + selector + " { " + opaque + " } }"
  ].join("\n");
}
