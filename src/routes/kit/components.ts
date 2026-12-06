/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * components.ts: Reusable UI components for PrismCast web pages.
 */

import type { ButtonSize, ButtonVariant, DialogSize, WizardRole } from "./components.shared.ts";
import { DIALOG_CLOSE_CLASS, DIALOG_CONTENT_CLASS, DIALOG_ESCAPE_ATTRIBUTE, DIALOG_SIZE_ATTRIBUTE, SERVICE_DISPLAY, WIZARD_ROLE_ATTRIBUTE, WIZARD_STEP_ATTRIBUTE,
  WIZARD_STEP_CLASS, buttonClass, wizardStepsId } from "./components.shared.ts";
import { ICON_ANCHOR, ICON_GRIP } from "./icons.ts";
import { escapeHtml, html, joinMarkup, scriptJson, serializeAttrs } from "../../utils/index.ts";
import { ACTION_ATTRIBUTES } from "./clientActions.shared.ts";
import type { DataBlock } from "./dataBlock.shared.ts";
import type { Markup } from "../../utils/index.ts";

/* This module provides reusable HTML component generators for consistent UI across PrismCast. Each component returns an HTML string that can be included in page
 * generation. Components carry class names whose rules under src/routes/styles/ read theme.ts's CSS custom properties, so each follows the theme's light and dark modes.
 */

/**
 * Generates a JSON data block the page reads as it starts, every block the server writes into a page written here. The data is written through scriptJson,
 * so no value can end the block early.
 * @param block - The block's name, which a shared file beside its writer declares with the wire type the block carries.
 * @param data - The block's data, of that wire type.
 * @returns HTML string for the data block.
 */
export function generateDataBlock<Data>(block: DataBlock<Data>, data: NoInfer<Data>): Markup {

  return html("<script type=\"application/json\" id=\"", escapeHtml(block.id), "\">", scriptJson(data), "</script>");
}

/**
 * Generates an annotated service display span. The client's processServiceDisplays pass renders each one via serviceIconHtml, as the page loads and after
 * any write that brings in new spans, drawing the appropriate icon + text combination. The server just emits the text with data attributes - all icon
 * rendering is client-side through the single serviceIconHtml path.
 * @param name - The service display name.
 * @param domain - The service's domain for icon fallback derivation. Undefined for services without a known domain.
 * @param iconUrl - Optional explicit icon URL to try before domain-derived fallbacks.
 * @param small - When true, uses the small icon variant.
 * @param logoOnly - When true, the pass draws the icon alone, with the name as its alternative text and as what shows if no icon loads.
 * @returns HTML span string with data attributes for client-side processing.
 */
export function serviceDisplaySpan(name: string, domain?: string, iconUrl?: string, small?: boolean, logoOnly?: boolean): Markup {

  const { attributes, className } = SERVICE_DISPLAY;
  const domainAttr = domain ? html(" ", attributes.domain, "=\"", escapeHtml(domain), "\"") : "";
  const iconAttr = iconUrl ? html(" ", attributes.iconUrl, "=\"", escapeHtml(iconUrl), "\"") : "";
  const sizeAttr = small ? html(" ", attributes.small) : "";
  const logoAttr = logoOnly ? html(" ", attributes.logoOnly) : "";

  return html("<span class=\"", className, "\"", domainAttr, iconAttr, sizeAttr, logoAttr, ">", escapeHtml(name), "</span>");
}

/**
 * A login's state as every login control shows it: verified, needing login, not yet verified, or tracked by nothing, as a URL the user typed is.
 */
export type LoginStatus = "needsLogin" | "notVerified" | "untracked" | "verified";

// What a login control says of each state.
export const LOGIN_STATE_WORDS: Readonly<Record<LoginStatus, string>> = {

  needsLogin: "Needs login",
  notVerified: "Not yet verified",
  untracked: "No login tracked",
  verified: "Verified"
};

/**
 * Reads the class a login control takes for a login's state, the one color scheme the channel row's login icon, the login panel's rows and the Services tab's
 * login buttons share: the success color for a verified login, the failure color for one needing login, and none otherwise.
 * @param status - The login's state.
 * @returns The class with its leading space, or an empty string.
 */
export function loginStateClass(status: LoginStatus): Markup {

  return html((status === "verified") ? " health-success" : (status === "needsLogin") ? " health-failed" : "");
}

/**
 * Renders the attributes of a menu's item that closes the menu: the browser's hide action on the menu, which runs once the item's own action has, so an item that
 * opens a dialog or copies a channel's address reads the menu's state before it hides.
 * @param menu - The menu's id.
 * @returns The attributes, to follow the item's other attributes.
 */
export function menuHideAttributes(menu: string): Markup {

  return html("popovertarget=\"", escapeHtml(menu), "\" popovertargetaction=\"hide\"");
}

/**
 * Renders the attributes of a menu that follow its id and class: the group role, its name and the auto popover its button invokes. The page's menus hold
 * buttons, boxes and a number field alike, which the menu role, holding menu items alone, would misdescribe, so a screen reader reads a menu's controls as one
 * group under its name. A menu one button opens is named by that button, and a menu every row shares takes no name here, because the page names it from the
 * button a press opens it from.
 * @param opener - The id of the button that opens the menu, for a menu one button opens.
 * @returns The attributes, to follow the menu's id and class.
 */
export function menuAttributes(opener?: string): Markup {

  return html("role=\"group\"", (opener === undefined) ? "" : html(" aria-labelledby=\"", escapeHtml(opener), "\""), " popover");
}

/**
 * Option item for select dropdown.
 */
export interface SelectOption {

  // Option label.
  label: string;

  // Whether this option is selected.
  selected?: boolean;

  // Option value.
  value: string;
}

/**
 * Options for select dropdown generation.
 */
export interface SelectOptions {

  // Whether the select is disabled.
  disabled?: boolean;

  // Hint text displayed below the select.
  hint?: string;

  // Select ID attribute.
  id: string;

  // Select name attribute.
  name: string;

  // Available options.
  options: SelectOption[];

  // Whether a selection is required.
  required?: boolean;
}

/**
 * Generates a form row with label and select dropdown.
 * @param label - The select label.
 * @param config - Select configuration options.
 * @returns HTML string for the form row.
 */
export function generateSelect(label: string, config: SelectOptions): Markup {

  const { disabled, hint, id, name, options, required } = config;

  const lines: Markup[] = [];

  lines.push(html("<div class=\"form-row\">"));
  lines.push(html("<label for=\"", escapeHtml(id), "\">", escapeHtml(label), "</label>"));

  const selectAttrs: Markup[] = [
    html("class=\"form-select\""),
    html("id=\"", escapeHtml(id), "\""),
    html("name=\"", escapeHtml(name), "\"")
  ];

  if(required) {

    selectAttrs.push(html("required"));
  }

  if(disabled) {

    selectAttrs.push(html("disabled"));
  }

  lines.push(html("<select ", joinMarkup(selectAttrs, " "), ">"));

  for(const option of options) {

    const selectedAttr = option.selected ? " selected" : "";

    lines.push(html("<option value=\"", escapeHtml(option.value), "\"", selectedAttr, ">", escapeHtml(option.label), "</option>"));
  }

  lines.push(html("</select>"));

  if(hint) {

    lines.push(html("<div class=\"hint\">", escapeHtml(hint), "</div>"));
  }

  lines.push(html("</div>"));

  return joinMarkup(lines, "\n");
}

// Wizard Modal.

/**
 * Button definition for a wizard modal footer.
 */
export interface WizardModalButton {

  // Button ID attribute. Required for buttons whose visibility is toggled by the client-side controller.
  id?: string;

  // Button label text.
  label: string;

  // The click action dispatched via the project-wide action dispatcher when the button is clicked. Mutually exclusive with role: role-tagged buttons are
  // managed by the client-side wizard controller (Back/Next/Close), action-tagged buttons are handled by the handler a feature registers through
  // registerAction. Custom buttons (Save, Apply, Finish) carry an action; standard navigation buttons carry a role instead.
  action?: string;

  // Optional per-instance data attributes carried alongside the action. Keys are emitted without the "data-" prefix; camelCase keys are converted to kebab-case
  // attribute names (e.g., { withTest: "true" } emits data-with-test="true"). The action's registered handler reads these through getAttribute when it needs
  // per-button data to decide what to do.
  data?: Record<string, string>;

  // Whether the dialog's Escape presses the button, for a dialog with no X whose button says what Escape means, as a question's way out does. The button carries
  // the Escape attribute after its own attributes.
  escape?: boolean;

  // An address the button opens in a new tab, written as a link with the button's classes in place of a button, for an act that leaves the page.
  href?: string;

  // Position in the footer. Left-positioned buttons sit on the leading edge (e.g., Back), right-positioned buttons sit on the trailing edge.
  position: "left" | "right";

  // Standard navigation role. When set, the button names it in WIZARD_ROLE_ATTRIBUTE and the wizard controller attaches its handler, once for each controller.
  // Mutually exclusive with action: role-tagged buttons are wizard-controller-managed, action-tagged buttons are action-dispatcher-managed.
  role?: WizardRole;

  // Button size (default: md).
  size?: ButtonSize;

  // Button style variant (default: secondary).
  variant?: ButtonVariant;

  // Whether the button is visible when the modal first renders. Defaults to true. A hidden button carries the hidden attribute, which the client controller
  // removes to show it.
  visible?: boolean;
}

/**
 * Configuration for generating a wizard modal shell. The shell provides consistent structure (the dialog's box, header, optional step indicator, content area,
 * optional error display, and footer buttons) across all wizard and dialog modals. Content rendering is handled by client-side JavaScript or by pre-filling the body
 * parameter for simple dialogs.
 */
export interface WizardModalOptions {

  // Pre-filled HTML body for the content area. When provided, the content div is populated server-side. When omitted, the content div is empty for client-side
  // rendering. Used by simple dialogs like Import/Export that render their body at page generation time.
  body?: Markup;

  // Footer buttons in display order. An empty list renders no footer, for a dialog whose body carries its own buttons.
  buttons: WizardModalButton[];

  // Whether the header carries the X close button. Defaults to true. Escape presses the X, so a dialog without one keeps Escape to itself unless a button of its
  // foot says what Escape means, as a question's way out does.
  closable?: boolean;

  // ID for the content div. Defaults to "{id}-content" when omitted.
  contentId?: string;

  // Arbitrary data-* attributes on the dialog element. Keys are attribute names without the "data-" prefix.
  dataAttributes?: Record<string, string>;

  // JSON data blocks to embed after the modal. Each entry is a complete <script type="application/json"> element string, as generateDataBlock writes it.
  dataBlocks?: readonly Markup[];

  // The ID of an element in the dialog that says what it asks, which the dialog's aria-describedby names, for a dialog whose title leaves that to its body.
  describedBy?: string;

  // Subtitle text rendered below the title inside the header. When present, the header uses flex-wrap to accommodate the description on a second line.
  description?: string;

  // ID for the validation error div. When provided, a .wizard-error div is rendered hidden between the content area and footer buttons.
  errorId?: string;

  // ID for the dialog element. Also used as a prefix for derived IDs (content, steps) when explicit IDs are not provided.
  id: string;

  // The click action dispatched when the X close button is clicked. Required for non-controller modals (Import/Export) where the X needs an action to close
  // the dialog. Optional for controller-managed modals: when omitted, the controller discovers the X by DIALOG_CLOSE_CLASS and attaches its own handler.
  closeAction?: string;

  // The size the dialog names in place of the default width, for narrower dialogs like Import/Export or a wider one like Edit Channel. The stylesheet draws
  // each size.
  size?: DialogSize;

  // Step labels for the step indicator. When omitted, no step indicator is rendered (used for simple dialogs). The first step is marked active by default.
  steps?: string[];

  // ID for the step indicator container. Defaults to "{id}-steps" when steps are provided. The client-side controller uses this to scope step indicator queries.
  stepsId?: string;

  // Modal title text.
  title: string;

  // A class for the title element, written after its id, for a title a page module reads by its class.
  titleClass?: string;

  // ID for the title element, which the dialog's aria-labelledby names. Defaults to "{id}-title". The client can update the title dynamically through it (e.g., "New" vs.
  // "Edit" mode).
  titleId?: string;
}

/**
 * Generates a wizard modal shell with consistent structure across all wizard and dialog modals. The shell is a dialog element holding a header (with optional
 * description and step indicator), a content area, an optional error display, and footer buttons. Content rendering is delegated to client-side JavaScript for
 * stepped wizards, or pre-filled via the body parameter for simple dialogs.
 *
 * @param options - Modal configuration.
 * @returns HTML string for the complete modal shell, including any embedded data blocks.
 */
export function generateWizardModal(options: WizardModalOptions): Markup {

  const { body, buttons, closable = true, closeAction, contentId, dataAttributes, dataBlocks, describedBy, description, errorId, id, size, steps, stepsId, title,
    titleClass, titleId } = options;

  const resolvedContentId = contentId ?? (id + "-content");
  const resolvedStepsId = stepsId ?? wizardStepsId(id);
  const resolvedTitleId = titleId ?? (id + "-title");

  const lines: Markup[] = [];

  /* The dialog element is the modal's box, closed until the page's dialog stack shows it, and named by its title. Its closedby keeps the browser's own close
   * requests from closing it behind the stack, which owns Escape. The optional size names the width the stylesheet gives the box, under the sheet's max-width,
   * which caps it against the viewport, so a narrow dialog keeps its gutters on a phone. The data-* attributes are used by client code to pass server state to
   * the client (e.g., setup-completed flag).
   */
  const rootAttrs: Markup[] = [
    html("id=\"", escapeHtml(id), "\""),
    html("class=\"wizard-modal\""),
    ...(size ? [html(DIALOG_SIZE_ATTRIBUTE, "=\"", escapeHtml(size), "\"")] : []),
    html("closedby=\"none\""),
    html("aria-labelledby=\"", escapeHtml(resolvedTitleId), "\"")
  ];

  if(describedBy) {

    rootAttrs.push(html("aria-describedby=\"", escapeHtml(describedBy), "\""));
  }

  if(dataAttributes) {

    for(const [ key, value ] of Object.entries(dataAttributes)) {

      rootAttrs.push(html("data-", escapeHtml(key), "=\"", escapeHtml(value), "\""));
    }
  }

  lines.push(html("<dialog ", joinMarkup(rootAttrs, " "), ">"));

  // Header. When a description is present, the header uses flex-wrap so the description can sit below the title row while the close button stays top-right.
  const headerClass = description ? "wizard-header wizard-header-wrap" : "wizard-header";

  lines.push(html("<div class=\"", headerClass, "\">"));

  lines.push(html("<h3 id=\"", escapeHtml(resolvedTitleId), "\"", titleClass ? html(" class=\"", escapeHtml(titleClass), "\"") : "", ">", escapeHtml(title),
    "</h3>"));

  // The X close button, which the dialog's Escape presses. Controller-managed modals omit closeAction and let the controller discover the button by class.
  // Non-controller modals (Import/Export) pass closeAction; the renderer emits it as a data-click-action that the project-wide action dispatcher routes to a
  // registered handler.
  if(closable) {

    lines.push(html("<button", serializeAttrs({

      "aria-label": "Close",
      "class": DIALOG_CLOSE_CLASS,
      [ACTION_ATTRIBUTES.click]: closeAction,
      type: "button"
    }), " ", DIALOG_ESCAPE_ATTRIBUTE, ">\u2715</button>"));
  }

  if(description) {

    lines.push(html("<div class=\"wizard-description\">", escapeHtml(description), "</div>"));
  }

  lines.push(html("</div>"));

  // Step indicator. Each step is a button holding a numbered circle and label, connected by horizontal lines. The first step is marked active and current, and
  // every marker starts disabled, because none is pressable until the client-side controller, which manages the active, completed and clickable states during
  // navigation, enables the steps visited before the current one.
  if(steps && (steps.length > 0)) {

    lines.push(html("<div class=\"wizard-steps\" id=\"", escapeHtml(resolvedStepsId), "\">"));

    for(const [ i, step ] of steps.entries()) {

      const stepClass = (i === 0) ? html(WIZARD_STEP_CLASS, " active") : WIZARD_STEP_CLASS;

      lines.push(html("<button type=\"button\" class=\"", stepClass, "\" ", WIZARD_STEP_ATTRIBUTE, "=\"", i + 1, "\"", (i === 0) ? " aria-current=\"step\"" : "",
        " disabled>", "<span class=\"step-circle\">", i + 1, "</span>",
        "<span class=\"step-label\">", escapeHtml(step), "</span></button>"));

      // Connecting line between steps. Omitted after the last step.
      if(i < steps.length - 1) {

        lines.push(html("<div class=\"wizard-step-line\"></div>"));
      }
    }

    lines.push(html("</div>"));
  }

  // Content area. Empty for client-rendered wizards, pre-filled for simple dialogs. Dialog modals (no step indicator) use wizard-content-compact to avoid the
  // min-height that stepped wizards need for consistent layout.
  const contentClass = (steps && (steps.length > 0)) ? DIALOG_CONTENT_CLASS : html(DIALOG_CONTENT_CLASS, " wizard-content-compact");

  lines.push(html("<div class=\"", contentClass, "\" id=\"", escapeHtml(resolvedContentId), "\">", body ?? "", "</div>"));

  // Validation error area. Only rendered when errorId is provided, and hidden until the client controller shows an error in it.
  if(errorId) {

    lines.push(html("<div id=\"", escapeHtml(errorId), "\" class=\"wizard-error\" hidden></div>"));
  }

  // Footer buttons. Left-positioned buttons (e.g., Back) sit on the leading edge, right-positioned buttons (Cancel, Next, Save) sit on the trailing edge.
  if(buttons.length > 0) {

    lines.push(html("<div class=\"wizard-buttons\">"));

    const leftButtons = buttons.filter((b) => (b.position === "left"));
    const rightButtons = buttons.filter((b) => (b.position === "right"));

    for(const btn of leftButtons) {

      lines.push(generateWizardButton(btn));
    }

    lines.push(html("<div class=\"wizard-buttons-right\">"));

    for(const btn of rightButtons) {

      lines.push(generateWizardButton(btn));
    }

    lines.push(html("</div>"));
    lines.push(html("</div>"));
  }

  lines.push(html("</dialog>"));

  // Embedded JSON data blocks sit outside the dialog so they are always accessible to client JavaScript regardless of whether it shows.
  if(dataBlocks) {

    for(const block of dataBlocks) {

      lines.push(block);
    }
  }

  return joinMarkup(lines, "\n");
}

/**
 * Generates the grip of a ranked row, the button the kit's reorder control drags and moves with Up and Down. A service list and the channel editor's source rows
 * render this one button, so each surface offers the same control.
 * @param options - The grip's options.
 * @param options.attributes - The button's own attributes on the row that holds it, such as its row control, written after its class.
 * @param options.disabled - Whether the grip starts disabled, as one on a row out of its list does.
 * @param options.name - The name of what the row ranks, for the button's label.
 * @returns The grip's HTML.
 */
export function generateRowGrip({ attributes = {}, disabled = false, name }: { readonly attributes?: Readonly<Record<string, string | boolean | undefined>>;
  readonly disabled?: boolean; readonly name: string; }): Markup {

  return html("<button", serializeAttrs({

    "aria-label": "Move " + name,
    "class": "service-grip",
    ...attributes,
    disabled,
    type: "button"
  }), ">", ICON_GRIP, "</button>");
}

/**
 * Generates the anchor toggle of a ranked row: a checkbox drawn as the anchor icon, checked while the row's source or service keeps the place its order gives it under
 * automatic ranking. A service list and the channel editor's source rows render this one control, so each surface offers the same toggle. Its name follows its state
 * through the stylesheet, which shows the label for the state the box is in, so no script keeps the name in step with a press. Its tooltip names that same label,
 * rendered here for the state the box starts in and kept in step by the page's writeAnchorTooltip wherever the state moves with no render. The tooltip sits on the
 * wrapping label rather than on the box, which already takes the label as its name, so the box carries no description repeating it.
 * @param options - The toggle's options.
 * @param options.action - The client action a change of the box runs.
 * @param options.anchored - Whether the box starts checked.
 * @param options.attributes - The box's own attributes on the row that holds it, such as its form name and value or its row control.
 * @param options.name - The name of what the row ranks, for the toggle's label.
 * @returns The toggle's HTML.
 */
export function generateAnchorToggle({ action, anchored, attributes = {}, name }: { readonly action: string; readonly anchored: boolean;
  readonly attributes?: Readonly<Record<string, string | boolean | undefined>>; readonly name: string; }): Markup {

  const labels = { anchored: "Release " + name, released: "Anchor " + name + " in place" };

  return html("<label", serializeAttrs({ "class": "anchor-toggle", title: anchored ? labels.anchored : labels.released }), "><input",
    serializeAttrs({ ...attributes, checked: anchored, "class": "anchor-box", [ACTION_ATTRIBUTES.change]: action, type: "checkbox" }), ">", ICON_ANCHOR,
    "<span class=\"anchor-label anchor-label-released\">", escapeHtml(labels.released), "</span><span class=\"anchor-label anchor-label-anchored\">",
    escapeHtml(labels.anchored), "</span></label>");
}

/**
 * Generates a single footer button for a wizard modal, or the link an address makes of it, which opens in a new tab. Internal helper used by generateWizardModal.
 * @param btn - Button configuration.
 * @returns HTML string for the button or the link.
 */
function generateWizardButton(btn: WizardModalButton): Markup {

  const classes = buttonClass(btn.variant ?? "secondary", btn.size);
  const visible = btn.visible ?? true;

  // Role and action are mutually exclusive: role-tagged buttons (Back/Next/Close) are discovered by the wizard controller via WIZARD_ROLE_ATTRIBUTE; action-tagged
  // buttons (Save/Apply/Finish) are dispatched by the project-wide action dispatcher via data-click-action. The renderer emits at most one of the two. Per-
  // instance data attributes from btn.data are merged in (without the "data-" prefix, so { withTest: "true" } emits data-with-test="true"). The class and the action
  // are serialized first and the role's attributes after them, so every footer button writes its attributes in one order.
  const attrs: Record<string, string | boolean | undefined> = {

    [WIZARD_ROLE_ATTRIBUTE]: btn.role,
    hidden: !visible,
    id: btn.id,
    type: "button"
  };

  if(btn.data) {

    for(const [ key, value ] of Object.entries(btn.data)) {

      attrs["data-" + key.replace(/[A-Z]/g, (c) => "-" + c.toLowerCase())] = value;
    }
  }

  if(btn.href) {

    return html("<a", serializeAttrs({ "class": classes, hidden: !visible, href: btn.href, id: btn.id, rel: "noopener", target: "_blank" }), ">",
      escapeHtml(btn.label), "</a>");
  }

  return html("<button", serializeAttrs({ "class": classes, [ACTION_ATTRIBUTES.click]: btn.role ? undefined : btn.action }), serializeAttrs(attrs),
    btn.escape ? html(" ", DIALOG_ESCAPE_ATTRIBUTE) : "", ">", escapeHtml(btn.label), "</button>");
}
