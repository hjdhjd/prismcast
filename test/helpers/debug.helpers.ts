/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * debug.helpers.ts: The sample of the debug category registry that the /debug page's DOM-runtime and browser suites drive the page with.
 */

import { DEBUG_CATEGORIES } from "../../src/utils/index.ts";

/* The rows read their categories from the registry rather than naming them, so they follow it as it changes: a namespaced group of more than one category, the
 * first of its categories, and a namespaceless category. A registry holding no such group or no such category leaves what it would supply empty, which each row
 * that needs it asserts against first.
 */

// Every category in the registry, in its order.
export const CATEGORIES: readonly string[] = DEBUG_CATEGORIES.map(({ category }) => category);

// The first namespaced group holding more than one category, with its categories in the registry's order.
const [ group = "", groupCategories = [] ] = Array.from(Map.groupBy(CATEGORIES.filter((category) => category.includes(":")),
  (category) => category.slice(0, category.indexOf(":")))).find(([ , members ]) => members.length > 1) ?? [];

// The group's prefix and its categories.
export const GROUP: string = group;

export const GROUP_CATEGORIES: readonly string[] = groupCategories;

// The group's first category, which a row excludes to leave the group partly enabled.
export const EXCLUDED: string = groupCategories[0] ?? "";

// The first namespaceless category.
export const STANDALONE: string = CATEGORIES.find((category) => !category.includes(":")) ?? "";
