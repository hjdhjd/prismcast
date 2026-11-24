/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * debug.shared.ts: The identifiers the /debug page's markup and its script share.
 */

/* The ids, id prefixes, class names, data-attribute names and action values that the server-side renderer writes into the page's markup and the page's script
 * queries and matches against. The renderer and the script each read these constants rather than writing the literals, so renaming one is a one-line change and
 * the markup and the script stay in lockstep. A shared file runs in Node and in the browser alike, so it imports nothing but other shared files.
 */

// HTML ids: the hidden form, its pattern input, and the pattern field the user types in.
export const FORM_ID = "debug-form";

export const FORM_PATTERN_ID = "debug-form-pattern";

export const PATTERN_FIELD_ID = "raw-pattern";

// HTML id prefixes: leaves and section parent toggles.
export const LEAF_ID_PREFIX = "cat-";

export const SECTION_ID_PREFIX = "group-";

// Class names of the containers that hold the script's delegated listeners: the action bar and the category pane.
export const ACTIONS_CLASS = "debug-actions";

export const PANE_CLASS = "debug-pane";

// Data-attribute names carried by leaf and action elements.
export const ATTR_ACTION = "data-debug-action";

export const ATTR_CATEGORY = "data-category";

export const ATTR_GROUP = "data-group";

export const ATTR_INDETERMINATE = "data-indeterminate";

// Action values for the data-debug-action attribute on the action-bar buttons.
export const ACTION_APPLY = "apply";

export const ACTION_DESELECT_ALL = "deselect-all";

export const ACTION_SELECT_ALL = "select-all";
