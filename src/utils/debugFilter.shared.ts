/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * debugFilter.shared.ts: The debug filter's pattern grammar and category match, which the server's runtime filter (debugFilter.ts) and the /debug page's
 * category boxes (webui/debug.ts) read, so the boxes a typed pattern checks are the categories Apply enables.
 */

/**
 * The structured form of a parsed filter pattern: the wildcard flag plus the include and exclude category sets.
 */
export interface ParsedDebugPattern {

  readonly excludes: ReadonlySet<string>;
  readonly includes: ReadonlySet<string>;
  readonly wildcard: boolean;
}

/**
 * Checks whether a category matches any pattern in the given set. A pattern matches if it equals the category exactly or if the category starts with the pattern
 * followed by a colon (prefix match for sub-categories).
 * @param category - The category to check.
 * @param patterns - The set of patterns to match against.
 * @returns True if the category matches any pattern.
 */
function matchesAny(category: string, patterns: ReadonlySet<string>): boolean {

  if(patterns.has(category)) {

    return true;
  }

  for(const pattern of patterns) {

    if(category.startsWith(pattern + ":")) {

      return true;
    }
  }

  return false;
}

/**
 * Parses a comma-separated pattern string into its structured form. Whitespace around commas is trimmed and empty tokens are dropped; "*" sets the wildcard, a
 * leading "-" makes the rest of the token an exclusion, and any other token is an include. Duplicate tokens collapse via the sets.
 * @param pattern - Comma-separated list of category patterns (e.g., "tuning:hulu,recovery,-streaming:ffmpeg").
 * @returns The parsed wildcard flag and include/exclude sets, freshly allocated.
 */
export function parseDebugPattern(pattern: string): ParsedDebugPattern {

  const excludes = new Set<string>();
  const includes = new Set<string>();
  let wildcard = false;

  for(const part of pattern.split(",").map((p) => p.trim()).filter((p) => p.length > 0)) {

    if(part === "*") {

      wildcard = true;
    } else if(part.startsWith("-")) {

      excludes.add(part.substring(1));
    } else {

      includes.add(part);
    }
  }

  return { excludes, includes, wildcard };
}

/**
 * Decides whether a parsed pattern enables a category. Exclusions are checked first and always win, even over the wildcard and over a more specific include;
 * then the wildcard enables everything left; then an include enables the category it names and every sub-category beneath it. A pattern with no wildcard and no
 * include enables nothing.
 * @param parsed - The parsed pattern.
 * @param category - The category to check (e.g., "tuning:hulu", "recovery:tab").
 * @returns True if the pattern enables the category.
 */
export function patternEnablesCategory(parsed: ParsedDebugPattern, category: string): boolean {

  if(matchesAny(category, parsed.excludes)) {

    return false;
  }

  return parsed.wildcard || matchesAny(category, parsed.includes);
}
