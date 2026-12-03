/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * motion.ts: The page's one reading of the reduced-motion preference, for the motion a script draws, which the stylesheet's guard cannot reach.
 */

/**
 * Reads whether the person prefers reduced motion. The preference is read at each call, so a change made while the page stands takes effect at the next motion a
 * script would draw: a row's glide, or a smooth scroll that becomes an instant one.
 * @returns Whether reduced motion is preferred.
 */
export function prefersReducedMotion(): boolean {

  return window.matchMedia("(prefers-reduced-motion: reduce)").matches;
}
