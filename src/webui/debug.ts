/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * debug.ts: The /debug page's entry module, which keeps the category checkboxes and the pattern field in step and posts the field through the page's form.
 */
import { ACTIONS_CLASS, ACTION_APPLY, ACTION_DESELECT_ALL, ACTION_SELECT_ALL, ATTR_ACTION, ATTR_CATEGORY, ATTR_GROUP, ATTR_INDETERMINATE, FORM_ID, FORM_PATTERN_ID,
  PANE_CLASS, PATTERN_FIELD_ID, SECTION_ID_PREFIX } from "../routes/debug.shared.ts";
import { attributeOf, pageElement } from "./kit/dom.ts";
import type { StartUp } from "./kit/startUps.ts";
import { runStartUps } from "./kit/startUps.ts";
import { startTheme } from "./kit/theme.ts";

/* The server renders the page (src/routes/debug.ts) with every state the boxes and the field start in, naming its ids, id prefixes, class names, attribute names
 * and action values from debug.shared.ts, which this module imports too, so the markup and the script cannot disagree on them. The page names this entry in its
 * head with a tag that holds the first paint until it has run, and the entry applies the stored theme first, as the landing page does, and keeps it in step with
 * the choice another tab stores. The page's own one effect at load is the indeterminate state of each partly enabled group's toggle, which no HTML attribute can
 * express: the field keeps the server's text and nothing is recomputed. Everything else is a response to the user, through delegated listeners: one change
 * listener on the pane for every checkbox and one click listener on the action bar, with the field's own input and keydown listeners.
 *
 * The field is written from the category boxes alone, never the group toggles, and the boxes are set from the field as it is typed, which never rewrites the
 * field. Apply posts the field through the page's hidden form, whose redirect reloads the page with the saved filter.
 *
 * The start-ups run through the kit's runner, as the landing page's do, and the page's one AbortController owns every listener a start-up adds. Nothing aborts
 * it in a user's page, and the DOM tier aborts it as it closes a page.
 */

/**
 * Reads the category boxes, the group toggles excluded, in document order.
 * @returns The boxes.
 */
function categoryBoxes(): HTMLInputElement[] {

  return Array.from(document.querySelectorAll<HTMLInputElement>("input[" + ATTR_CATEGORY + "]"));
}

/**
 * Reads the category boxes of one group, in document order.
 * @param prefix - The group's prefix.
 * @returns The boxes.
 */
function groupBoxes(prefix: string): HTMLInputElement[] {

  return categoryBoxes().filter((box) => box.getAttribute(ATTR_GROUP) === prefix);
}

/**
 * Sets a group's toggle from its category boxes: checked when every box is, indeterminate when some but not all are.
 * @param prefix - The group's prefix.
 */
function updateGroup(prefix: string): void {

  const toggle = document.getElementById(SECTION_ID_PREFIX + prefix);

  if(!(toggle instanceof HTMLInputElement)) {

    return;
  }

  const boxes = groupBoxes(prefix);
  const checked = boxes.filter((box) => box.checked).length;

  toggle.checked = checked === boxes.length;
  toggle.indeterminate = (checked > 0) && (checked < boxes.length);
}

/**
 * Writes the field from the category boxes, in document order: * when every box is checked, and otherwise the checked categories as a comma list, which is
 * empty when none is.
 * @param field - The pattern field.
 */
function writeField(field: HTMLInputElement): void {

  const boxes = categoryBoxes();
  const selected = boxes.filter((box) => box.checked).map((box) => attributeOf(box, ATTR_CATEGORY));

  field.value = (selected.length === boxes.length) ? "*" : selected.join(",");
}

/**
 * Sets the category boxes from the field as typed, leaving the field as it stands, and then each group's toggle. The field's parts are trimmed and the empty
 * ones dropped. An exclusion wins over the wildcard and over any name, wherever it stands, and a name or an exclusion matches a category exactly or as its prefix
 * before a colon, so an empty field unchecks every box.
 * @param field - The pattern field.
 */
function readField(field: HTMLInputElement): void {

  const parts = field.value.split(",").map((part) => part.trim()).filter((part) => part.length > 0);
  const excluded = parts.filter((part) => part.startsWith("-")).map((part) => part.slice(1));
  const named = parts.filter((part) => (part !== "*") && !part.startsWith("-"));
  const wildcard = parts.includes("*");
  const matches = (category: string, name: string): boolean => (category === name) || category.startsWith(name + ":");
  const boxes = categoryBoxes();

  for(const box of boxes) {

    const category = attributeOf(box, ATTR_CATEGORY);

    box.checked = !excluded.some((name) => matches(category, name)) && (wildcard || named.some((name) => matches(category, name)));
  }

  for(const prefix of new Set(boxes.map((box) => box.getAttribute(ATTR_GROUP)).filter((group) => group !== null))) {

    updateGroup(prefix);
  }
}

/**
 * Sets every checkbox on the page, the group toggles included, clears every indeterminate state, and writes the field.
 * @param checked - Whether the boxes end checked.
 * @param field - The pattern field.
 */
function selectAll(checked: boolean, field: HTMLInputElement): void {

  for(const box of document.querySelectorAll<HTMLInputElement>("input[type=\"checkbox\"]")) {

    box.checked = checked;
    box.indeterminate = false;
  }

  writeField(field);
}

/**
 * Starts the debug page: marks each partly enabled group's toggle and wires the pane, the action bar and the field.
 * @param signal - The page's signal, which owns the listeners.
 */
function startDebugPage(signal: AbortSignal): void {

  const actions = pageElement("." + ACTIONS_CLASS, HTMLElement);
  const field = pageElement("#" + PATTERN_FIELD_ID, HTMLInputElement);
  const form = pageElement("#" + FORM_ID, HTMLFormElement);
  const formPattern = pageElement("#" + FORM_PATTERN_ID, HTMLInputElement);
  const pane = pageElement("." + PANE_CLASS, HTMLElement);

  // Apply posts the field's value, untrimmed, through the page's hidden form.
  const applyPattern = (): void => {

    formPattern.value = field.value;
    form.submit();
  };

  // The HTML checked attribute cannot express a partly enabled group, so the server marks its toggle with a bare attribute and the page applies the state.
  for(const toggle of document.querySelectorAll<HTMLInputElement>("[" + ATTR_INDETERMINATE + "]")) {

    toggle.indeterminate = true;
  }

  // A section prefix in a checkbox's id marks a group toggle, which sets its category boxes, a group attribute marks a grouped category box, which sets its
  // group's toggle, and a box with neither is a standalone category. Every change then writes the field.
  pane.addEventListener("change", (event) => {

    const target = event.target;

    if(!(target instanceof HTMLInputElement) || (target.type !== "checkbox")) {

      return;
    }

    if(target.id.startsWith(SECTION_ID_PREFIX)) {

      for(const box of groupBoxes(target.id.slice(SECTION_ID_PREFIX.length))) {

        box.checked = target.checked;
      }

      target.indeterminate = false;
    } else {

      const group = target.getAttribute(ATTR_GROUP);

      if(group !== null) {

        updateGroup(group);
      }
    }

    writeField(field);
  }, { signal });

  // Each button declares its action through an attribute, and a click on anything inside a button resolves to the button.
  actions.addEventListener("click", (event) => {

    const button = (event.target instanceof Element) ? event.target.closest("[" + ATTR_ACTION + "]") : null;

    switch(button?.getAttribute(ATTR_ACTION)) {

      case ACTION_APPLY: {

        applyPattern();

        break;
      }

      case ACTION_DESELECT_ALL: {

        selectAll(false, field);

        break;
      }

      case ACTION_SELECT_ALL: {

        selectAll(true, field);

        break;
      }

      default: {

        break;
      }
    }
  }, { signal });

  field.addEventListener("input", () => {

    readField(field);
  }, { signal });

  field.addEventListener("keydown", (event) => {

    if(event.key === "Enter") {

      event.preventDefault();
      applyPattern();
    }
  }, { signal });
}

/**
 * The page's controller, whose signal every start-up's listeners take.
 */
export const pageController = new AbortController();

// The start-ups, in the order they run.
const startUps: readonly StartUp[] = [ startTheme, startDebugPage ];

runStartUps(startUps, pageController.signal);
