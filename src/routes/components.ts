/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * components.ts: Reusable UI components for PrismCast web pages.
 */
import { ICON_ANCHOR, ICON_GRIP } from "./icons.ts";
import { escapeHtml, serializeAttrs } from "../utils/index.ts";

/* This module provides reusable HTML component generators for consistent UI across PrismCast. Each component returns an HTML string that can be included in page
 * generation. Components use CSS custom properties from theme.ts for styling, so each follows the theme's light and dark modes.
 */

/**
 * Button variant for styling.
 */
export type ButtonVariant = "danger" | "delete" | "edit" | "primary" | "secondary";

/**
 * Button size for styling.
 */
export type ButtonSize = "md" | "sm";

/**
 * Options for button generation.
 */
export interface ButtonOptions {

  // The click action dispatched via the project-wide action dispatcher (window.registerAction). The renderer emits this as a data-click-action attribute; the
  // dispatcher in shared.ts looks up the registered handler and invokes it on click. Omit when the button has no click behavior (e.g., a disabled placeholder).
  action?: string;

  // Additional CSS classes.
  className?: string;

  // Whether the button is disabled.
  disabled?: boolean;

  // Button ID attribute.
  id?: string;

  // Button size (default: md).
  size?: ButtonSize;

  // Button type attribute (default: button).
  type?: "button" | "reset" | "submit";

  // Button style variant.
  variant: ButtonVariant;
}

/**
 * Generates a button HTML element.
 * @param label - The button label text.
 * @param options - Button configuration options.
 * @returns HTML string for the button.
 */
export function generateButton(label: string, options: ButtonOptions): string {

  const { action, className, disabled, id, size = "md", type = "button", variant } = options;

  const classes = [ "btn", "btn-" + variant ];

  if(size === "sm") {

    classes.push("btn-sm");
  }

  if(className) {

    classes.push(className);
  }

  // The attribute set is serialized through serializeAttrs so the leading-space contract, HTML escaping, and conditional emission (undefined/false -> omit;
  // boolean true -> bare attribute name) all live in one place. Property order is alphabetical to match the project's style.
  return "<button" + serializeAttrs({

    "class": classes.join(" "),
    "data-click-action": action,
    disabled: disabled,
    id: id,
    type: type
  }) + ">" + escapeHtml(label) + "</button>";
}

/**
 * The badge styles. Every badge the page draws takes one of these styles, and each variant's stylesheet rule and its color tokens derive from this tuple, so a
 * variant added here is styled by the rule the stylesheet maps from it and owes its tokens in the theme.
 */
export const BADGE_VARIANTS = [ "env", "flag", "next-stream", "restart", "tag" ] as const;

/**
 * Badge variant for styling, derived from BADGE_VARIANTS.
 */
export type BadgeVariant = typeof BADGE_VARIANTS[number];

/**
 * Options for badge generation.
 */
export interface BadgeOptions {

  // The click action dispatched via the project-wide action dispatcher, emitted as a data-click-action attribute as ButtonOptions.action is. Omit when the badge
  // has no click behavior.
  action?: string;

  // Additional CSS classes, emitted after the badge's own classes.
  className?: string;

  // Per-badge data-* attributes, keyed by attribute names without the "data-" prefix and emitted as given, as WizardModalOptions.dataAttributes is. A click
  // handler reads them through the element's dataset.
  dataAttributes?: Readonly<Record<string, string>>;

  // The tooltip text.
  title?: string;

  // The badge style.
  variant: BadgeVariant;
}

/**
 * Generates a badge HTML element. The attribute set is serialized through serializeAttrs, as generateButton's is, so escaping and the omission of an absent
 * attribute live in one place. The status script ships this function and serializeAttrs to the browser by their source, so the stream table draws its badge
 * through this same builder: its body references only its parameters, serializeAttrs, escapeHtml and browser built-ins, and calls no other helper, because any
 * other binding does not exist where the shipped copy runs.
 *
 * A badge carrying a click action is a button of type button, so the keyboard reaches it and a press runs its action, and one without is a span. The element
 * follows from the action alone, so the shipped copy reads no option beyond the ones it already passes.
 * @param label - The badge label text.
 * @param options - Badge configuration options.
 * @returns HTML string for the badge.
 */
export function generateBadge(label: string, options: BadgeOptions): string {

  const { action, className, dataAttributes = {}, title, variant } = options;
  const element = action ? "button" : "span";
  const attributes: Record<string, string | undefined> = {

    "class": "badge badge-" + variant + (className ? (" " + className) : ""),
    "data-click-action": action,
    title: title,
    type: action ? "button" : undefined
  };

  for(const [ name, value ] of Object.entries(dataAttributes)) {

    attributes["data-" + name] = value;
  }

  return "<" + element + serializeAttrs(attributes) + ">" + escapeHtml(label) + "</" + element + ">";
}

/**
 * Generates a status indicator (colored dot with label).
 * @param status - The status type (healthy, error, etc.).
 * @param label - The label text.
 * @returns HTML string for the status indicator.
 */
export function generateStatusIndicator(status: string, label: string): string {

  return "<span class=\"status-indicator status-" + escapeHtml(status) + "\"><span class=\"status-dot\">&#9679;</span> " + escapeHtml(label) + "</span>";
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
export function serviceDisplaySpan(name: string, domain?: string, iconUrl?: string, small?: boolean, logoOnly?: boolean): string {

  const domainAttr = domain ? " data-domain=\"" + escapeHtml(domain) + "\"" : "";
  const iconAttr = iconUrl ? " data-icon-url=\"" + escapeHtml(iconUrl) + "\"" : "";
  const sizeAttr = small ? " data-sm" : "";
  const logoAttr = logoOnly ? " data-logo-only" : "";

  return "<span class=\"provider-display\"" + domainAttr + iconAttr + sizeAttr + logoAttr + ">" + escapeHtml(name) + "</span>";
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
export function loginStateClass(status: LoginStatus): string {

  return (status === "verified") ? " health-success" : (status === "needsLogin") ? " health-failed" : "";
}

/**
 * Options for text input generation.
 */
export interface TextInputOptions {

  // Whether the input is disabled.
  disabled?: boolean;

  // Hint text displayed below the input.
  hint?: string;

  // Input ID attribute.
  id: string;

  // Maximum value (for number inputs).
  max?: number;

  // Minimum value (for number inputs).
  min?: number;

  // Input name attribute.
  name: string;

  // Pattern for validation.
  pattern?: string;

  // Placeholder text.
  placeholder?: string;

  // Whether the input is required.
  required?: boolean;

  // Step value (for number inputs).
  step?: string;

  // Input type (text, number, url, etc.).
  type?: string;

  // Current value.
  value?: string;
}

/**
 * Generates a form row with label and text input.
 * @param label - The input label.
 * @param options - Input configuration options.
 * @returns HTML string for the form row.
 */
export function generateTextInput(label: string, options: TextInputOptions): string {

  const { disabled, hint, id, max, min, name, pattern, placeholder, required, step, type = "text", value = "" } = options;

  const lines: string[] = [];

  lines.push("<div class=\"form-row\">");
  lines.push("<label for=\"" + escapeHtml(id) + "\">" + escapeHtml(label) + "</label>");

  const inputAttrs: string[] = [
    "type=\"" + type + "\"",
    "id=\"" + escapeHtml(id) + "\"",
    "name=\"" + escapeHtml(name) + "\"",
    "value=\"" + escapeHtml(value) + "\""
  ];

  if(required) {

    inputAttrs.push("required");
  }

  if(disabled) {

    inputAttrs.push("disabled");
  }

  if(pattern) {

    inputAttrs.push("pattern=\"" + escapeHtml(pattern) + "\"");
  }

  if(placeholder) {

    inputAttrs.push("placeholder=\"" + escapeHtml(placeholder) + "\"");
  }

  if(min !== undefined) {

    inputAttrs.push("min=\"" + String(min) + "\"");
  }

  if(max !== undefined) {

    inputAttrs.push("max=\"" + String(max) + "\"");
  }

  if(step) {

    inputAttrs.push("step=\"" + escapeHtml(step) + "\"");
  }

  lines.push("<input " + inputAttrs.join(" ") + ">");

  if(hint) {

    lines.push("<div class=\"hint\">" + escapeHtml(hint) + "</div>");
  }

  lines.push("</div>");

  return lines.join("\n");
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
export function generateSelect(label: string, config: SelectOptions): string {

  const { disabled, hint, id, name, options, required } = config;

  const lines: string[] = [];

  lines.push("<div class=\"form-row\">");
  lines.push("<label for=\"" + escapeHtml(id) + "\">" + escapeHtml(label) + "</label>");

  const selectAttrs: string[] = [
    "class=\"form-select\"",
    "id=\"" + escapeHtml(id) + "\"",
    "name=\"" + escapeHtml(name) + "\""
  ];

  if(required) {

    selectAttrs.push("required");
  }

  if(disabled) {

    selectAttrs.push("disabled");
  }

  lines.push("<select " + selectAttrs.join(" ") + ">");

  for(const option of options) {

    const selectedAttr = option.selected ? " selected" : "";

    lines.push("<option value=\"" + escapeHtml(option.value) + "\"" + selectedAttr + ">" + escapeHtml(option.label) + "</option>");
  }

  lines.push("</select>");

  if(hint) {

    lines.push("<div class=\"hint\">" + escapeHtml(hint) + "</div>");
  }

  lines.push("</div>");

  return lines.join("\n");
}

/**
 * Generates a section container with optional heading.
 * @param content - The section content (HTML).
 * @param heading - Optional section heading.
 * @param headingLevel - Heading level (2 or 3, default 3).
 * @returns HTML string for the section.
 */
export function generateSection(content: string, heading?: string, headingLevel: 2 | 3 = 3): string {

  const lines: string[] = [];

  lines.push("<div class=\"section\">");

  if(heading) {

    lines.push("<h" + String(headingLevel) + ">" + escapeHtml(heading) + "</h" + String(headingLevel) + ">");
  }

  lines.push(content);
  lines.push("</div>");

  return lines.join("\n");
}

/**
 * Generates a panel header with title and optional action button.
 * @param title - The panel title.
 * @param actionHtml - Optional action button HTML (not escaped).
 * @returns HTML string for the panel header.
 */
export function generatePanelHeader(title: string, actionHtml?: string): string {

  const lines: string[] = [];

  lines.push("<div class=\"panel-header\">");
  lines.push("<h2>" + escapeHtml(title) + "</h2>");

  if(actionHtml) {

    lines.push(actionHtml);
  }

  lines.push("</div>");

  return lines.join("\n");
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
  // managed by the client-side wizard controller (Back/Next/Close), action-tagged buttons are handled via window.registerAction. Custom buttons (Save, Apply,
  // Finish) carry an action; standard navigation buttons carry a role instead.
  action?: string;

  // Optional per-instance data attributes carried alongside the action. Keys are emitted without the "data-" prefix; camelCase keys are converted to kebab-case
  // attribute names (e.g., { withTest: "true" } emits data-with-test="true"). The action's registered handler reads these via target.dataset.* when it needs
  // per-button data to decide what to do.
  data?: Record<string, string>;

  // Position in the footer. Left-positioned buttons sit on the leading edge (e.g., Back), right-positioned buttons sit on the trailing edge.
  position: "left" | "right";

  // Standard navigation role. When set, the button emits a data-wizard-role attribute and the controller attaches its handler from inside the IIFE closure.
  // Mutually exclusive with action: role-tagged buttons are wizard-controller-managed, action-tagged buttons are action-dispatcher-managed.
  role?: "back" | "close" | "next";

  // Button size (default: md).
  size?: ButtonSize;

  // Button style variant (default: secondary).
  variant?: ButtonVariant;

  // Whether the button is visible when the modal first renders. Defaults to true. Hidden buttons have display: none and are shown by the client controller.
  visible?: boolean;
}

/**
 * Configuration for generating a wizard modal shell. The shell provides consistent structure (overlay, header, optional step indicator, content area, optional
 * error display, and footer buttons) across all wizard and dialog modals. Content rendering is handled by client-side JavaScript or by pre-filling the body
 * parameter for simple dialogs.
 */
export interface WizardModalOptions {

  // Pre-filled HTML body for the content area. When provided, the content div is populated server-side. When omitted, the content div is empty for client-side
  // rendering. Used by simple dialogs like Import/Export that render their body at page generation time.
  body?: string;

  // Footer buttons in display order. An empty list renders no footer, for a dialog whose body carries its own buttons.
  buttons: WizardModalButton[];

  // Whether the header carries the X close button. Defaults to true. A dialog without one keeps Escape to itself, because Escape is the X.
  closable?: boolean;

  // ID for the content div. Defaults to "{id}-content" when omitted.
  contentId?: string;

  // Arbitrary data-* attributes on the modal root element. Keys are attribute names without the "data-" prefix.
  dataAttributes?: Record<string, string>;

  // JSON data blocks to embed after the modal. Each entry is a complete <script type="application/json"> element string.
  dataBlocks?: string[];

  // The ID of an element in the dialog that says what it asks, which the root's aria-describedby names, for a dialog whose title leaves that to its body.
  describedBy?: string;

  // Subtitle text rendered below the title inside the header. When present, the header uses flex-wrap to accommodate the description on a second line.
  description?: string;

  // ID for the validation error div. When provided, a .wizard-error div is rendered between the content area and footer buttons.
  errorId?: string;

  // ID for the modal root element. Also used as a prefix for derived IDs (content, steps) when explicit IDs are not provided.
  id: string;

  // The click action dispatched when the X close button is clicked. Required for non-controller modals (Import/Export) where the X needs an action to close
  // the dialog. Optional for controller-managed modals: when omitted, the controller discovers the .wizard-close button and attaches its own handler from
  // inside the IIFE closure.
  closeAction?: string;

  // Step labels for the step indicator. When omitted, no step indicator is rendered (used for simple dialogs). The first step is marked active by default.
  steps?: string[];

  // ID for the step indicator container. Defaults to "{id}-steps" when steps are provided. The client-side controller uses this to scope step indicator queries.
  stepsId?: string;

  // Modal title text.
  title: string;

  // ID for the title element, which the root's aria-labelledby names. Defaults to "{id}-title". The client can update the title dynamically through it (e.g., "New" vs.
  // "Edit" mode).
  titleId?: string;

  // The width of the modal content box in place of the default, for narrower dialogs like Import/Export. The sheet's max-width on the box still caps it.
  width?: string;
}

/**
 * Generates a wizard modal shell with consistent structure across all wizard and dialog modals. The shell includes an overlay, header (with optional description
 * and step indicator), a content area, an optional error display, and footer buttons. Content rendering is delegated to client-side JavaScript for stepped wizards,
 * or pre-filled via the body parameter for simple dialogs.
 *
 * @param options - Modal configuration.
 * @returns HTML string for the complete modal shell, including any embedded data blocks.
 */
export function generateWizardModal(options: WizardModalOptions): string {

  const { body, buttons, closable = true, closeAction, contentId, dataAttributes, dataBlocks, describedBy, description, errorId, id, steps, stepsId, title, titleId,
    width } = options;

  const resolvedContentId = contentId ?? (id + "-content");
  const resolvedStepsId = stepsId ?? (id + "-steps");
  const resolvedTitleId = titleId ?? (id + "-title");

  const lines: string[] = [];

  // Modal root. The data-* attributes are used by client code to pass server state to the client (e.g., setup-completed flag).
  const rootAttrs: string[] = [
    "id=\"" + escapeHtml(id) + "\"",
    "class=\"wizard-modal\"",
    "style=\"display: none;\"",
    "role=\"dialog\"",
    "aria-modal=\"true\"",
    "aria-labelledby=\"" + escapeHtml(resolvedTitleId) + "\""
  ];

  if(describedBy) {

    rootAttrs.push("aria-describedby=\"" + escapeHtml(describedBy) + "\"");
  }

  if(dataAttributes) {

    for(const [ key, value ] of Object.entries(dataAttributes)) {

      rootAttrs.push("data-" + escapeHtml(key) + "=\"" + escapeHtml(value) + "\"");
    }
  }

  lines.push("<div " + rootAttrs.join(" ") + ">");

  // Content box. The optional width narrows the dialog for simpler modals like Import/Export. It sets the box's width under the sheet's max-width, which caps
  // the box against the viewport, so a narrow dialog keeps its gutters on a phone.
  const contentBoxStyle = width ? " style=\"width: " + escapeHtml(width) + ";\"" : "";

  lines.push("<div class=\"wizard-modal-content\"" + contentBoxStyle + ">");

  // Header. When a description is present, the header uses flex-wrap so the description can sit below the title row while the close button stays top-right.
  const headerClass = description ? "wizard-header wizard-header-wrap" : "wizard-header";

  lines.push("<div class=\"" + headerClass + "\">");

  lines.push("<h3 id=\"" + escapeHtml(resolvedTitleId) + "\">" + escapeHtml(title) + "</h3>");

  // The X close button. Controller-managed modals omit closeAction and let the controller discover the button by class. Non-controller modals (Import/Export)
  // pass closeAction; the renderer emits it as a data-click-action that the project-wide action dispatcher routes to a registered handler.
  if(closable) {

    lines.push("<button" + serializeAttrs({

      "aria-label": "Close",
      "class": "wizard-close",
      "data-click-action": closeAction,
      type: "button"
    }) + ">\u2715</button>");
  }

  if(description) {

    lines.push("<div class=\"wizard-description\">" + escapeHtml(description) + "</div>");
  }

  lines.push("</div>");

  // Step indicator. Each step is a button holding a numbered circle and label, connected by horizontal lines. The first step is marked active and current, and
  // every marker starts disabled, because none is pressable until the client-side controller, which manages the active, completed and clickable states during
  // navigation, enables the steps visited before the current one.
  if(steps && (steps.length > 0)) {

    lines.push("<div class=\"wizard-steps\" id=\"" + escapeHtml(resolvedStepsId) + "\">");

    for(const [ i, step ] of steps.entries()) {

      const stepClass = (i === 0) ? "wizard-step active" : "wizard-step";

      lines.push("<button type=\"button\" class=\"" + stepClass + "\" data-step=\"" + String(i + 1) + "\"" + ((i === 0) ? " aria-current=\"step\"" : "") + " disabled>" +
        "<span class=\"step-circle\">" + String(i + 1) + "</span>" +
        "<span class=\"step-label\">" + escapeHtml(step) + "</span></button>");

      // Connecting line between steps. Omitted after the last step.
      if(i < steps.length - 1) {

        lines.push("<div class=\"wizard-step-line\"></div>");
      }
    }

    lines.push("</div>");
  }

  // Content area. Empty for client-rendered wizards, pre-filled for simple dialogs. Dialog modals (no step indicator) use wizard-content-compact to avoid the
  // min-height that stepped wizards need for consistent layout.
  const contentClass = (steps && (steps.length > 0)) ? "wizard-content" : "wizard-content wizard-content-compact";

  lines.push("<div class=\"" + contentClass + "\" id=\"" + escapeHtml(resolvedContentId) + "\">" + (body ?? "") + "</div>");

  // Validation error area. Only rendered when errorId is provided.
  if(errorId) {

    lines.push("<div id=\"" + escapeHtml(errorId) + "\" class=\"wizard-error\" style=\"display: none;\"></div>");
  }

  // Footer buttons. Left-positioned buttons (e.g., Back) sit on the leading edge, right-positioned buttons (Cancel, Next, Save) sit on the trailing edge.
  if(buttons.length > 0) {

    lines.push("<div class=\"wizard-buttons\">");

    const leftButtons = buttons.filter((b) => (b.position === "left"));
    const rightButtons = buttons.filter((b) => (b.position === "right"));

    for(const btn of leftButtons) {

      lines.push(generateWizardButton(btn));
    }

    lines.push("<div class=\"wizard-buttons-right\">");

    for(const btn of rightButtons) {

      lines.push(generateWizardButton(btn));
    }

    lines.push("</div>");
    lines.push("</div>");
  }

  // Close content box and modal root.
  lines.push("</div>");
  lines.push("</div>");

  // Embedded JSON data blocks sit outside the modal div so they are always accessible to client JavaScript regardless of modal visibility.
  if(dataBlocks) {

    for(const block of dataBlocks) {

      lines.push(block);
    }
  }

  return lines.join("\n");
}

/**
 * Generates the grip of a ranked row, the button the shared reorder control in the page's script drags and moves with Up and Down. A service list and the channel
 * editor's source rows render this one button, so each surface offers the same control.
 * @param name - The name of what the row ranks, for the button's label.
 * @param disabled - Whether the grip starts disabled, as one on a row out of its list does.
 * @returns The grip's HTML.
 */
export function generateRowGrip(name: string, disabled = false): string {

  return "<button" + serializeAttrs({

    "aria-label": "Move " + name,
    "class": "service-grip",
    "data-service-control": "grip",
    disabled,
    type: "button"
  }) + ">" + ICON_GRIP + "</button>";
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
  readonly attributes?: Readonly<Record<string, string | boolean | undefined>>; readonly name: string; }): string {

  const labels = { anchored: "Release " + name, released: "Anchor " + name + " in place" };

  return "<label" + serializeAttrs({ "class": "anchor-toggle", title: anchored ? labels.anchored : labels.released }) + "><input" + serializeAttrs({ ...attributes,
    checked: anchored, "class": "anchor-box", "data-change-action": action, type: "checkbox" }) + ">" + ICON_ANCHOR +
    "<span class=\"anchor-label anchor-label-released\">" + escapeHtml(labels.released) + "</span><span class=\"anchor-label anchor-label-anchored\">" +
    escapeHtml(labels.anchored) + "</span></label>";
}

/**
 * Generates a single footer button for a wizard modal. Internal helper used by generateWizardModal.
 * @param btn - Button configuration.
 * @returns HTML string for the button element.
 */
function generateWizardButton(btn: WizardModalButton): string {

  const variant = btn.variant ?? "secondary";
  const size = btn.size ?? "md";
  const visible = btn.visible ?? true;

  const classes = [ "btn", "btn-" + variant ];

  if(size === "sm") {

    classes.push("btn-sm");
  }

  // Role and action are mutually exclusive: role-tagged buttons (Back/Next/Close) are discovered by the wizard controller via data-wizard-role; action-tagged
  // buttons (Save/Apply/Finish) are dispatched by the project-wide action dispatcher via data-click-action. The renderer emits at most one of the two. Per-
  // instance data attributes from btn.data are merged in (without the "data-" prefix, so { withTest: "true" } emits data-with-test="true").
  const attrs: Record<string, string | boolean | undefined> = {

    "class": classes.join(" "),
    "data-click-action": btn.role ? undefined : btn.action,
    "data-wizard-role": btn.role,
    id: btn.id,
    style: visible ? undefined : "display: none;",
    type: "button"
  };

  if(btn.data) {

    for(const [ key, value ] of Object.entries(btn.data)) {

      attrs["data-" + key.replace(/[A-Z]/g, (c) => "-" + c.toLowerCase())] = value;
    }
  }

  return "<button" + serializeAttrs(attrs) + ">" + escapeHtml(btn.label) + "</button>";
}
