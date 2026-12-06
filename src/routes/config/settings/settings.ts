/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * settings.ts: Settings UI and route handlers for the PrismCast configuration interface.
 */

import { ACTIONS, actionAttribute } from "../../kit/clientActions.shared.ts";
import { ADVANCED_TAB, SETTINGS_TAB } from "../../../config/settings/settingsTabs.shared.ts";
import type { ApplyConfigurationResult, RestartResult } from "./save.ts";
import type { ApplyResult, ChangeRejection, ConfigChange, ConfigChangePartition } from "../../../config/settings/reactivity.ts";
import { CAPTURE_BASELINE_CODEC, RECOGNIZED_CODECS } from "../../../types/index.ts";
import { CHECKBOX_LIST_ATTRIBUTE, CHECKBOX_LIST_GRID_CLASS, DEFAULT_VALUE_ATTRIBUTE, DEPENDS_DISABLED_CLASS, DEPENDS_ON_ATTRIBUTE, PENDING_KIND_ATTRIBUTE,
  PENDING_PATH_ATTRIBUTE, formatSettingCount, writeCheckboxList } from "../vocabulary.shared.ts";
import type { CaptureCodec, Config, Nullable } from "../../../types/index.ts";
import { ConfigurationRejectedError, getCaptureCodecAllowlist, getConfigurationGap, getDefaults, getLoadedConfiguration, validateInteger,
  validateNumber } from "../../../config/settings/configuration.ts";
import { DEFAULTS, getEnvOverrides, getNestedValue, isEqualToDefault, setNestedValue } from "../../../config/settings/userConfig.ts";
import type { Express, Request, Response } from "express";
import { LOG, escapeHtml, html, isPlainObject, isRunningAsService, joinMarkup, sanitizeString, serializeAttrs, stringifySorted } from "../../../utils/index.ts";
import type { PendingMarker, SettingsSave } from "./settings.shared.ts";
import { SETTINGS_EXPORT_FILE_NAME, generateSettingModifiedDot, generateSettingResetButton, settingFieldId } from "./settings.shared.ts";
import { applyConfigurationChange, describeConfigurationOutcome, scheduleRestartExit } from "./save.ts";
import { getEffectiveCaptureCodec, isCaptureCodecSupported, resolveVideoBitrateMode } from "../../../streaming/codec.ts";
import { getSettingsSections, getUITabs } from "../../../config/settings/settingsLayout.ts";
import { isSchemaVersion, migrateConfigDocument } from "../../../config/settings/store/migrations.ts";
import { readRequestBody, sendErrorResponse, sendFormErrors, sendSuccess, sendValidationError } from "../http/envelope.ts";
import { CONFIG_METADATA } from "../../../config/settings/settingsCatalog.ts";
import type { Markup } from "../../../utils/index.ts";
import { REACTIVITY_BADGES } from "../vocabulary.ts";
import type { SettingMetadata } from "../../../config/settings/settingsCatalog.ts";
import type { SettingsSection } from "../../../config/settings/settingsLayout.ts";
import type { UserConfig } from "../../../config/settings/store/configFile.ts";
import { VIDEO_QUALITY_PRESETS } from "../../../config/settings/presets.ts";
import { agreeing } from "../../../utils/rules/words.shared.ts";
import { defaultServiceOrder } from "../../../config/services/services.ts";
import { generateBadge } from "../../kit/components.shared.ts";
import { getConfigFilePath } from "../../../config/paths.ts";
import { readConfig } from "../../../config/settings/store/configFile.ts";

/* The checkboxList setting type renders a grid of checkboxes backed by a hidden JSON array input. Each checkboxList field specifies a listItemsKey that identifies
 * which item provider to use. The registry maps keys to functions that return the list of items to render. Keeping the registry in the routes layer (not the config
 * layer) preserves the dependency direction - routes can import the codec module and the browser layer, config cannot.
 */

/**
 * A single item in a checkboxList setting. Each item renders as a labeled checkbox with optional per-item disabled state. The item provider must return ALL valid
 * values for the config field - both toggleable and fixed items - so that validation has the complete set.
 */
interface ListItem {

  // When true, the checkbox is rendered as disabled with its disabledReason shown.
  disabled?: boolean;

  // Explanation shown when the item is disabled.
  disabledReason?: string;

  // When true, the item is always present in the config array and cannot be toggled by the user. Rendered as a checked, disabled checkbox to communicate the
  // non-negotiable baseline. Fixed items are included in validation but excluded from user interaction.
  fixed?: boolean;

  // Human-readable label displayed next to the checkbox, the item alone: the checkbox of a fixed item adds that it is always enabled.
  label: string;

  // Value stored in the JSON array when the checkbox is checked.
  value: string;
}

/* The capture-codec items' words: each recognized codec's label, and the reason each codec other than the baseline states when this GPU cannot capture it. Each
 * table is keyed by the codec types, so a codec added to the recognized list cannot compile until the form decides its label and, unless it is the baseline,
 * its reason. Which codecs are fixed and which are available is the codec module's answer, so the form holds only these words. A label names its codec alone,
 * which the Default line reads, and the " (always enabled)" suffix is the fixed item's checkbox's, which the grid appends to whichever codec is the baseline.
 */
const CAPTURE_CODEC_LABELS: Readonly<Record<CaptureCodec, string>> = {

  h264: "H.264",
  hevc: "HEVC"
};

const CAPTURE_CODEC_REASONS: Readonly<Record<Exclude<CaptureCodec, typeof CAPTURE_BASELINE_CODEC>, string>> = {

  hevc: "Requires GPU with HEVC hardware encoding."
};

// Registry of list item providers for checkboxList settings. Each key matches a listItemsKey value in CONFIG_METADATA.
const LIST_ITEM_PROVIDERS: Record<string, () => ListItem[]> = {

  // Every recognized codec in order: the baseline as the fixed item, and every other codec disabled while this GPU cannot capture it.
  captureCodecs: (): ListItem[] => RECOGNIZED_CODECS.map((codec): ListItem => (codec === CAPTURE_BASELINE_CODEC) ?
    { fixed: true, label: CAPTURE_CODEC_LABELS[codec], value: codec } :
    { disabled: !isCaptureCodecSupported(codec), disabledReason: CAPTURE_CODEC_REASONS[codec], label: CAPTURE_CODEC_LABELS[codec], value: codec })
};

/**
 * Reads the items of a checkboxList setting from the provider its listItemsKey names: the one reading the checkbox grid, the save's validation and the Default
 * line take, so each names the same items.
 * @param setting - The setting metadata.
 * @returns The setting's items, none for a setting whose key names no provider.
 */
function listItemsOf(setting: SettingMetadata): ListItem[] {

  const provider = setting.listItemsKey ? LIST_ITEM_PROVIDERS[setting.listItemsKey] : undefined;

  return provider ? provider() : [];
}

/**
 * Reads the choices a select setting offers, each with the words its option shows: the one reading the select and the Default line take, so a choice reads
 * alike wherever the form names it. The quality presets come from the preset table, each by its friendly name rather than its id, and every preset is offered
 * unconditionally: a capture is sized to the resolution its channel delivers, never above whichever preset is chosen, because the surface is emulated rather
 * than taken from the display. Every other setting offers its valid values as they are stored, and a setting with none offers no choice, its control a box, a
 * list or a field.
 * @param setting - The setting metadata.
 * @returns The choices, in the order the select offers them.
 */
function selectChoices(setting: SettingMetadata): readonly { readonly label: string; readonly value: string }[] {

  if(!setting.validValues || (setting.validValues.length === 0)) {

    return [];
  }

  if(setting.path === "streaming.qualityPreset") {

    return VIDEO_QUALITY_PRESETS.map((preset) => ({ label: preset.name, value: preset.id }));
  }

  return setting.validValues.map((value) => ({ label: value, value }));
}

/* A setting whose metadata names a lockoutKey has its control decided at render by the lockout provider the key names: the provider reads the saved
 * configuration the form renders and answers the notice shown under the control when it disables it, or undefined when the control is live. The registry sits
 * beside the list item providers for the same reason theirs does - routes can read the codec module and the browser layer, config cannot - and a provider
 * disables only the form's control, the configuration's corrections being what hold a value.
 */

// The Video Bitrate Mode control's notice on a machine that cannot hold a constant rate.
const CONSTANT_BITRATE_LOCKOUT = "Chrome holds a constant bitrate only with a hardware encoder on Linux or Windows, so captures on this machine run at a " +
  "variable bitrate.";

// Registry of lockout providers. Each key matches a lockoutKey value in CONFIG_METADATA.
const LOCKOUT_PROVIDERS: Record<string, (saved: Readonly<Config>) => string | undefined> = {

  // The control is disabled wherever a constant request resolves to variable for the codec a stream registers with under the saved allowlist.
  videoBitrateMode: (saved: Readonly<Config>): string | undefined => {

    return (resolveVideoBitrateMode("constant", getEffectiveCaptureCodec(getCaptureCodecAllowlist(saved))) === "constant") ? undefined : CONSTANT_BITRATE_LOCKOUT;
  }
};

/**
 * Formats a value for display, converting numbers to human-readable strings where appropriate.
 * @param value - The value to format.
 * @param settingType - Gates thousands-separator grouping; a value of "port" suppresses comma grouping so port numbers render without separators.
 * @returns Formatted string for display.
 */
function formatValueForDisplay(value: unknown, settingType?: string): string {

  if((value === null) || (value === undefined)) {

    return "";
  }

  if(typeof value === "number") {

    // Format large numbers with commas for readability, except for port numbers where commas would be confusing.
    if((value >= 1000) && (settingType !== "port")) {

      return value.toLocaleString();
    }

    return String(value);
  }

  if(typeof value === "string") {

    return value;
  }

  // Config values are always primitives (string, number, boolean). Numbers and strings are handled above.
  const primitive: boolean = value as boolean;

  return String(primitive);
}

/**
 * Converts a stored value to a display value using the setting's displayDivisor.
 * @param value - The stored value.
 * @param setting - The setting metadata.
 * @returns The display value.
 */
function toDisplayValue(value: unknown, setting: SettingMetadata): Nullable<number | string> {

  if((value === null) || (value === undefined)) {

    return null;
  }

  // Array values (e.g., checkboxList) are written as a checkbox list's hidden input holds its value.
  if(Array.isArray(value)) {

    return writeCheckboxList(value);
  }

  if((typeof value === "number") && setting.displayDivisor) {

    const displayValue = value / setting.displayDivisor;

    // Determine precision: explicit displayPrecision, or 2 for floats, or 1 for integers with displayDivisor (to handle values like 1500ms -> 1.5s).
    const precision = setting.displayPrecision ?? ((setting.type === "float") ? 2 : 1);

    return Number(displayValue.toFixed(precision));
  }

  // Boolean values pass through as strings for display.
  if(typeof value === "boolean") {

    return String(value);
  }

  return value as number | string;
}

/**
 * Gets the effective unit to display for a setting.
 * @param setting - The setting metadata.
 * @returns The unit string to display.
 */
function getDisplayUnit(setting: SettingMetadata): string | undefined {

  return setting.displayUnit ?? setting.unit;
}

/**
 * The setting types whose values are free text a user types or pastes, as opposed to a number, a boolean, or a structured list. Values of these types are
 * sanitized at every ingress, which is what the matching arm of parseFormValue does for the form save and what the import handler does for a JSON document.
 */
const TEXT_SETTING_TYPES = new Set<SettingMetadata["type"]>([ "host", "path", "string" ]);

/**
 * Mapping of units that require pluralization to their singular and plural forms. Abbreviations like "ms", "kbps", "fps" do not need pluralization and are not
 * included here. Uses Partial<Record> to indicate that not all string keys have values.
 */
const UNIT_PLURALIZATION: Partial<Record<string, { plural: string; singular: string }>> = {

  minutes: { plural: "minutes", singular: "minute" },
  seconds: { plural: "seconds", singular: "second" }
};

/**
 * Formats a unit string with correct pluralization based on the value. Returns singular form when value is 1, plural otherwise. Units not in the pluralization
 * mapping (abbreviations) pass through unchanged.
 * @param value - The numeric value to check for pluralization.
 * @param unit - The unit string to format.
 * @returns The correctly pluralized unit string.
 */
function formatUnitForValue(value: number, unit: string): string {

  const forms = UNIT_PLURALIZATION[unit];

  if(!forms) {

    return unit;
  }

  return agreeing(value, forms.singular, forms.plural);
}

/**
 * Gets the effective min value for display (converted if displayDivisor is set).
 * @param setting - The setting metadata.
 * @returns The min value for the input field.
 */
function getDisplayMin(setting: SettingMetadata): number | undefined {

  if((setting.min === undefined) || !setting.displayDivisor) {

    return setting.min;
  }

  return setting.min / setting.displayDivisor;
}

/**
 * Gets the effective max value for display (converted if displayDivisor is set).
 * @param setting - The setting metadata.
 * @returns The max value for the input field.
 */
function getDisplayMax(setting: SettingMetadata): number | undefined {

  if((setting.max === undefined) || !setting.displayDivisor) {

    return setting.max;
  }

  return setting.max / setting.displayDivisor;
}

/**
 * Reads whether a form field (input or select) takes the wide field's width, which a field whose value reads long takes, every other field taking the standard
 * width. A number is measured in the digits its displayed maximum needs, accounting for displayDivisor conversion.
 * @param setting - The setting metadata.
 * @returns True when the field takes the wide width.
 */
function isWideField(setting: SettingMetadata): boolean {

  // A port fits the standard width, and a choice takes the wide one when one of its words runs long.
  if(setting.type === "port") {

    return false;
  }

  if(setting.validValues && (setting.validValues.length > 0)) {

    return Math.max(...setting.validValues.map((v) => v.length)) > 12;
  }

  // A number takes the wide width once its displayed maximum runs long, a float's decimal point and fractional digits counted among its characters, and a number
  // with no maximum takes the standard width.
  if((setting.type === "integer") || (setting.type === "float")) {

    const displayMax = getDisplayMax(setting);

    return (displayMax !== undefined) && ((Math.max(1, Math.floor(Math.log10(Math.abs(displayMax))) + 1) + ((setting.type === "float") ? 3 : 0)) >= 8);
  }

  // Hosts, paths and every other string take the wide width. A host can be an address such as "192.168.100.100" or a name.
  return true;
}

export interface SettingsFormContext {

  // The settings an environment variable owns, each with the value it supplies.
  readonly envOverrides: ReadonlyMap<string, string>;

  // The saved settings the running process has not taken, keyed by path.
  readonly pending: ReadonlyMap<string, PendingMarker>;
}

// One gap bucket's changes and the marker kind each of them carries.
interface PendingBucket {

  // The bucket's changes, in the gap's order.
  readonly changes: readonly ConfigChange[];

  // The marker kind of every change in the bucket.
  readonly kind: PendingMarker["kind"];
}

// The marker sentence of each kind, given the running value as the form displays it. Keyed by the kind union, so a kind added later cannot compile until
// it decides its sentence.
const PENDING_SENTENCES: Readonly<Record<PendingMarker["kind"], (running: string) => string>> = {

  restart: (running: string): string => REACTIVITY_BADGES.restart.title + " Running value: " + running + ".",
  unrealized: (running: string): string => "Saved, but not applied yet. Running value: " + running + ". The next save retries it."
};

// The outcome of one save by setting, mapped over ApplyResult's buckets, so a bucket added there cannot compile until the response builder fills it.
export type SettingsSaveChanges = Readonly<Record<Exclude<keyof ApplyResult, "rejected">, readonly string[]>> & {

  // The changes this save asked for that a handler refused, each with its reason.
  readonly rejected: readonly ChangeRejection[];
};

// The data a settings save or import answers with. An object type rather than an interface, because the envelope types data as a string-keyed record.
export type SettingsSaveData = Readonly<Pick<RestartResult, "activeStreams" | "deferred" | "willRestart">> & {

  // What this save's reconcile did: every value it realized, a retried one included, and this save's own restart-held and refused changes.
  readonly changes: SettingsSaveChanges;

  // Every saved setting the running server has not taken, read once the save resolved. The client replaces its markers from it.
  readonly pending: readonly PendingMarker[];
};

/**
 * Reads a setting's value as its control shows it: the one reading the Default line and the pending markers take, so a value reads the same wherever the
 * form names it. A checkbox list reads as its members' labels joined, or none when it has no member; a missing value reads as empty, as its field shows it; a
 * choice reads as its option's words, a quality preset by its name; a box reads as on or off; a number reads in display units, grouped unless the setting is a
 * port, with its unit pluralized by the number; any other value reads as its display text with its unit appended as declared.
 * @param value - The value, in storage units.
 * @param setting - The setting metadata.
 * @returns The value's text with its display unit.
 */
function formatSettingValue(value: unknown, setting: SettingMetadata): string {

  const choices = selectChoices(setting);
  const displayUnit = getDisplayUnit(setting);
  const displayValue = toDisplayValue(value, setting);
  let text: string;

  if(setting.type === "checkboxList") {

    const items = listItemsOf(setting);
    const members = Array.isArray(value) ? value as string[] : [];

    text = (members.length > 0) ? members.map((member) => items.find((item) => item.value === member)?.label ?? member).join(", ") : "none";
  } else if(displayValue === null) {

    text = "empty";
  } else if(choices.length > 0) {

    text = choices.find((choice) => choice.value === String(displayValue))?.label ?? String(displayValue);
  } else if(setting.type === "boolean") {

    text = (displayValue === "true") ? "on" : "off";
  } else if(typeof displayValue === "number") {

    text = formatValueForDisplay(displayValue, setting.type);
  } else {

    text = displayValue;
  }

  if(!displayUnit) {

    return text;
  }

  return text + " " + ((typeof displayValue === "number") ? formatUnitForValue(displayValue, displayUnit) : displayUnit);
}

/**
 * Derives the pending view of a configuration gap: one entry for each saved setting the running process has not taken, keyed by path in the settings' declared
 * order, each carrying the marker sentence the form shows. The view is derived from the gap on every call and stored nowhere, which is why a save's response
 * carries all of it rather than a change against an earlier view.
 * @param gap - The gap to project, the live gap between the running configuration and the loaded snapshot by default.
 * @returns The pending settings, keyed by path.
 */
export function collectPendingSettings(gap: ConfigChangePartition = getConfigurationGap()): ReadonlyMap<string, PendingMarker> {

  const buckets: { readonly [Bucket in keyof ConfigChangePartition]: PendingBucket } = {

    held: { changes: gap.held, kind: "restart" },
    live: { changes: gap.live, kind: "unrealized" },
    nextStream: { changes: gap.nextStream, kind: "unrealized" }
  };
  const filed = new Map<string, { readonly change: ConfigChange; readonly kind: PendingMarker["kind"] }>();

  for(const bucket of Object.values(buckets)) {

    for(const change of bucket.changes) {

      filed.set(change.path, { change, kind: bucket.kind });
    }
  }

  // Walking the metadata settings rather than looking each gap path up means no lookup can miss, and the view comes out in the order the form renders.
  const pending = new Map<string, PendingMarker>();

  for(const setting of Object.values(CONFIG_METADATA).flat()) {

    const entry = filed.get(setting.path);

    if(!entry) {

      continue;
    }

    // The gap accessor diffs the running configuration against the loaded snapshot, so a change's previous value is the running one the marker names.
    const running = entry.change.previous;

    pending.set(setting.path, { kind: entry.kind, path: setting.path, text: PENDING_SENTENCES[entry.kind](formatSettingValue(running, setting)) });
  }

  return pending;
}

/**
 * What one settings field renders from.
 */
interface SettingFieldOptions {

  // The saved value the form shows, in storage units.
  readonly currentValue: unknown;

  // The default value, in storage units.
  readonly defaultValue: unknown;

  // The notice the setting's lockout provider answered, undefined when the control is live.
  readonly disabledReason: string | undefined;

  // The value an environment variable supplies when it owns the setting, undefined otherwise.
  readonly envOverride: string | undefined;

  // The setting's pending entry when the running process has not taken its saved value, undefined otherwise.
  readonly pending: PendingMarker | undefined;

  // The setting's metadata.
  readonly setting: SettingMetadata;
}

/**
 * Generates HTML for a single setting form field. The setting's validValues and type choose the control: a select dropdown when validValues is non-empty,
 * otherwise a hidden-input-plus-checkbox pair for a boolean, a hidden JSON input with a checkbox grid for a checkboxList, and a text or number input for every
 * other type. The field's row stands in columns: its words, the label over the description and the lines beneath it, then its control's column, the reset
 * ahead of the control where the field differs from its default. Its pending marker follows the row, across the field's width.
 * @param options - The setting, the saved value the form shows, its default, its environment override, and its pending entry.
 * @returns HTML string for the form field.
 */
function generateSettingField(options: SettingFieldOptions): Markup {

  const { currentValue, defaultValue, disabledReason, envOverride, pending, setting } = options;

  const isDisabled = (envOverride !== undefined) || (disabledReason !== undefined);
  const inputId = escapeHtml(settingFieldId(setting.path));
  const inputName = escapeHtml(setting.path);
  const isModified = !isDisabled && !isEqualToDefault(currentValue, defaultValue);

  // Convert values for display.
  const displayValue = toDisplayValue(currentValue, setting);
  const displayDefault = toDisplayValue(defaultValue, setting);
  const displayUnit = getDisplayUnit(setting);
  const displayMin = getDisplayMin(setting);
  const displayMax = getDisplayMax(setting);

  // A setting that offers choices renders as a select dropdown.
  const choices = selectChoices(setting);
  const hasValidValues = choices.length > 0;

  // A boolean with no valid values renders as a checkbox. The row class and the branch that renders the checkbox each read this, so a row's class and its
  // control cannot disagree.
  const isCheckbox = !hasValidValues && (setting.type === "boolean");

  // Check if this setting depends on a boolean toggle the saved configuration turns off. The depends-disabled class applies a visual grey-out without actually
  // disabling the inputs, so values are still submitted during save. The toggle is read from the saved configuration every field renders from, so the grey-out
  // agrees with the toggle the form shows.
  const dependsOnId = setting.dependsOn ? settingFieldId(setting.dependsOn) : undefined;
  const isDependencyDisabled = setting.dependsOn ? !getNestedValue(getLoadedConfiguration(), setting.dependsOn) : false;

  // A group whose toggle is off carries the grey-out. A changed field shows its dot and a locked one its disabled control and notice, so neither marks the group.
  const groupClass = isDependencyDisabled ? html("form-group ", DEPENDS_DISABLED_CLASS) : "form-group";

  // Build the opening div with optional data-depends-on attribute for client-side toggle behavior.
  const dependsAttr = dependsOnId ? html(" ", DEPENDS_ON_ATTRIBUTE, "=\"", escapeHtml(dependsOnId), "\"") : "";

  // A row whose control is a checkbox is a checkbox row, as the channel forms' checkbox rows are, so in a narrow form it keeps its box beside its words.
  const rowClass = isCheckbox ? "form-row form-row-checkbox" : "form-row";

  const lines: Markup[] = [
    html("<div class=\"", groupClass, "\"", dependsAttr, ">"),
    html("<div class=\"", rowClass, "\">"),
    html("<div class=\"form-text\">"),
    html("<label class=\"form-label\" for=\"", inputId, "\">")
  ];

  // Add modified indicator before label text.
  if(isModified) {

    lines.push(generateSettingModifiedDot());
  }

  lines.push(escapeHtml(setting.label));

  // The class badge tells the user when a save of the setting takes effect, before the click. A class whose promise a save already makes carries none.
  const classBadge = REACTIVITY_BADGES[setting.reactivity];

  if(classBadge) {

    lines.push(generateBadge(classBadge.label, { title: classBadge.title, variant: classBadge.variant }));
  }

  if(envOverride !== undefined) {

    lines.push(generateBadge("ENV", { variant: "env" }));
  }

  lines.push(html("</label>"));
  lines.push(html("<div class=\"form-description\">", escapeHtml(setting.description), "</div>"));

  // Add the lockout provider's notice under a control its provider disabled.
  if(disabledReason) {

    lines.push(html("<div class=\"form-warning\">", escapeHtml(disabledReason), "</div>"));
  }

  // Add the default value hint, read as the pending markers read a value.
  lines.push(html("<div class=\"form-default\">Default: ", escapeHtml(formatSettingValue(defaultValue, setting)), "</div>"));

  // Add env var override notice if applicable.
  if(isDisabled && setting.envVar && envOverride) {

    lines.push(html("<div class=\"form-env\">Overridden by environment variable: <code>", escapeHtml(setting.envVar), "=",
      escapeHtml(envOverride), "</code></div>"));
  }

  // The control's column follows the field's words. A modified field's reset leads it, ahead of the control, as the page's own rewrite of the mark places it.
  lines.push(html("</div>"));
  lines.push(html("<div class=\"form-control\">"));

  if(isModified) {

    lines.push(generateSettingResetButton(setting.path));
  }

  // A unit stands inside its field: the control and its unit share one wrapper, which the stylesheet draws as the field's box around the two of them.
  if(displayUnit) {

    lines.push(html("<span class=\"form-affix\">"));
  }

  if(hasValidValues) {

    // Render as select dropdown.
    const selectAttrs: Markup[] = [
      html("class=\"form-select", isWideField(setting) ? " field-wide" : "", "\""),
      html("id=\"", inputId, "\""),
      html("name=\"", inputName, "\""),
      html(DEFAULT_VALUE_ATTRIBUTE, "=\"", escapeHtml(String(displayDefault ?? "")), "\"")
    ];

    if(isDisabled) {

      selectAttrs.push(html("disabled"));
    }

    if(isDependencyDisabled) {

      selectAttrs.push(html("tabindex=\"-1\""));
    }

    lines.push(html("<select ", joinMarkup(selectAttrs, " "), ">"));

    // A boolean's choices hold its value as a string, so its stored value is compared stringified.
    const selectedValue = (setting.type === "boolean") ? String(currentValue) : currentValue;

    for(const choice of choices) {

      lines.push(html("<option value=\"", escapeHtml(choice.value), "\"", (choice.value === selectedValue) ? " selected" : "", ">", escapeHtml(choice.label),
        "</option>"));
    }

    lines.push(html("</select>"));
  } else if(isCheckbox) {

    // Render boolean as a checkbox. A hidden input with value "false" precedes the checkbox so that unchecking submits "false". Without it an unchecked box
    // submits nothing, the save handler skips the path, and the merge keeps the saved true, so the uncheck would be lost.
    const isChecked = (currentValue === true) || (currentValue === "true");
    const defaultStr = defaultValue ? "true" : "false";

    lines.push(html("<input type=\"hidden\" name=\"", inputName, "\" value=\"false\">"));

    const checkboxAttrs: Markup[] = [
      html("class=\"form-checkbox\""),
      html("type=\"checkbox\""),
      html("id=\"", inputId, "\""),
      html("name=\"", inputName, "\""),
      html("value=\"true\""),
      html(DEFAULT_VALUE_ATTRIBUTE, "=\"", escapeHtml(defaultStr), "\"")
    ];

    if(isChecked) {

      checkboxAttrs.push(html("checked"));
    }

    if(isDisabled) {

      checkboxAttrs.push(html("disabled"));
    }

    if(isDependencyDisabled) {

      checkboxAttrs.push(html("tabindex=\"-1\""));
    }

    lines.push(html("<input ", joinMarkup(checkboxAttrs, " "), ">"));
  } else if(setting.type === "checkboxList") {

    // Render as a grid of checkboxes backed by a hidden input that holds the JSON array value, each in the control's column, the hidden input first. The
    // listItemsKey identifies which provider function in LIST_ITEM_PROVIDERS to call for the checkbox items.
    const currentArray = Array.isArray(currentValue) ? currentValue as string[] : [];
    const defaultArray = Array.isArray(defaultValue) ? defaultValue as string[] : [];
    const hiddenValue = escapeHtml(writeCheckboxList(currentArray));
    const hiddenDefault = escapeHtml(writeCheckboxList(defaultArray));

    lines.push(html("<input type=\"hidden\" id=\"", inputId, "\" name=\"", inputName, "\" value=\"", hiddenValue,
      "\" ", DEFAULT_VALUE_ATTRIBUTE, "=\"", hiddenDefault, "\" ", CHECKBOX_LIST_ATTRIBUTE, ">"));

    lines.push(html("<div class=\"", CHECKBOX_LIST_GRID_CLASS, "\">"));

    for(const item of listItemsOf(setting)) {

      // Fixed items are always checked and disabled - they represent non-negotiable baseline values. Disabled items are conditionally unavailable (e.g., GPU
      // capability missing). Each renders as a disabled checkbox, for its own reason, its label drawn as one that takes no press.
      const isDisabled = (item.fixed === true) || (item.disabled === true);
      const checked = (item.fixed || currentArray.includes(item.value)) ? " checked" : "";

      lines.push(html("<label class=\"", isDisabled ? "checkbox-list-item checkbox-list-item-disabled" : "checkbox-list-item", "\">"));
      lines.push(html("<input type=\"checkbox\" value=\"", escapeHtml(item.value), "\"", checked, isDisabled ? " disabled" : "",
        " ", actionAttribute("change", ACTIONS.updateCheckboxList), "> ", escapeHtml(item.label), item.fixed ? " (always enabled)" : ""));

      if(item.disabled && item.disabledReason) {

        lines.push(html("<span class=\"checkbox-list-reason\"> - ", escapeHtml(item.disabledReason), "</span>"));
      }

      lines.push(html("</label>"));
    }

    lines.push(html("</div>"));
  } else {

    // Render as input field.
    const inputType = (setting.type === "float") ? "number" : (((setting.type === "integer") || (setting.type === "port")) ? "number" : "text");

    // Calculate step for arrow key increments. With a displayDivisor and a min, the step is auto-derived: when the min in display units is between 0 and 1
    // (exclusive), use it as the step (e.g., 500ms -> 0.5s step); otherwise the step is 1 whole display unit. A float with no displayDivisor steps by 0.01 so
    // two-decimal values stay reachable, and every other number steps by one display unit. This gives meaningful arrow increments and constrains input to a
    // sensible value grid (e.g., 0.5, 1.0, 1.5, ... for half-second steps).
    let step = 1;

    if(setting.displayDivisor && (setting.min !== undefined)) {

      const displayMin = setting.min / setting.displayDivisor;

      step = (displayMin > 0) && (displayMin < 1) ? displayMin : 1;
    } else if(setting.type === "float") {

      step = 0.01;
    }

    const inputAttrs: Markup[] = [
      html("class=\"form-input", isWideField(setting) ? " field-wide" : "", "\""),
      html("type=\"", inputType, "\""),
      html("id=\"", inputId, "\""),
      html("name=\"", inputName, "\""),
      html(DEFAULT_VALUE_ATTRIBUTE, "=\"", escapeHtml(String(displayDefault ?? "")), "\"")
    ];

    // Add value.
    if(displayValue !== null) {

      inputAttrs.push(html("value=\"", escapeHtml(String(displayValue)), "\""));
    }

    // Add step for numbers.
    if(inputType === "number") {

      inputAttrs.push(html("step=\"", step, "\""));
    }

    // Add min/max if specified (using display values).
    if(displayMin !== undefined) {

      inputAttrs.push(html("min=\"", displayMin, "\""));
    }

    if(displayMax !== undefined) {

      inputAttrs.push(html("max=\"", displayMax, "\""));
    }

    // Disable when the value is overridden by an environment variable or locked out by its lockout provider.
    if(isDisabled) {

      inputAttrs.push(html("disabled"));
    }

    if(isDependencyDisabled) {

      inputAttrs.push(html("tabindex=\"-1\""));
    }

    lines.push(html("<input ", joinMarkup(inputAttrs, " "), ">"));
  }

  // Add the unit label if present, closing the wrapper it shares with its control.
  if(displayUnit) {

    lines.push(html("<span class=\"form-unit\">", escapeHtml(displayUnit), "</span></span>"));
  }

  // Close the control's column and the row.
  lines.push(html("</div>"));
  lines.push(html("</div>"));

  // Every field carries one marker slot, holding the server's sentence and the marker's kind when the saved value is not the running one and hidden otherwise,
  // so a save's response fills or clears it as text without creating markup.
  lines.push(html("<div", serializeAttrs({ "class": "form-pending" }), serializeAttrs({ [PENDING_PATH_ATTRIBUTE]: setting.path }),
    serializeAttrs({ [PENDING_KIND_ATTRIBUTE]: pending?.kind, hidden: pending === undefined }), ">", escapeHtml(pending?.text ?? ""), "</div>"));
  lines.push(html("</div>"));

  return joinMarkup(lines, "\n");
}

/**
 * Validates a single setting value (in storage units, after conversion from display units).
 *
 * The validator is the shared gate for both value ingress paths - the settings form save and the whole-document JSON import - so it assumes nothing about
 * upstream coercion and checks the runtime type of every value it accepts. It rejects, it never repairs: the value that passes here is the value that is
 * persisted, so a document whose field carries the wrong type draws an error naming that field rather than landing on disk and taking effect at the next boot.
 *
 * @param setting - The setting metadata.
 * @param value - The value to validate (in storage units).
 * @returns Validation error message if invalid, undefined if valid.
 */
function validateSettingValue(setting: SettingMetadata, value: unknown): string | undefined {

  // Allow empty string for path type (means null/autodetect).
  if((setting.type === "path") && ((value === "") || (value === null))) {

    return undefined;
  }

  // Validate string type with validValues.
  if((setting.type === "string") && setting.validValues && (setting.validValues.length > 0)) {

    if(!setting.validValues.includes(value as string)) {

      return setting.label + " must be one of: " + setting.validValues.join(", ") + ".";
    }

    return undefined;
  }

  // Validate based on type.
  switch(setting.type) {

    case "boolean": {

      if(typeof value !== "boolean") {

        return setting.label + " must be true or false.";
      }

      return undefined;
    }

    case "checkboxList": {

      if(!Array.isArray(value)) {

        return setting.label + " must be a list.";
      }

      // Derive valid values from the list item provider registry. Each checkboxList validates against its own provider's items, not a hardcoded set.
      const validValues = new Set(listItemsOf(setting).map((item) => item.value));

      for(const entry of value as string[]) {

        if(!validValues.has(entry)) {

          return setting.label + " must hold only values PrismCast supports.";
        }
      }

      return undefined;
    }

    case "integer":
    case "port": {

      if(typeof value !== "number") {

        return setting.label + " must be a number.";
      }

      const error = validateInteger(setting.label, value, setting);

      return error ?? undefined;
    }

    case "float": {

      if(typeof value !== "number") {

        return setting.label + " must be a number.";
      }

      const error = validateNumber(setting.label, value, setting);

      return error ?? undefined;
    }

    case "host": {

      if((typeof value !== "string") || (value.trim() === "")) {

        return setting.label + " must be a non-empty string.";
      }

      return undefined;
    }

    case "path": {

      // A path is any string. The empty and null forms mean autodetect and were already accepted by the guard at the top.
      if(typeof value !== "string") {

        return setting.label + " must be a string.";
      }

      return undefined;
    }

    case "string": {

      // A free-form string carries no value constraint beyond being one. Settings that restrict their values declare validValues and were handled above.
      if(typeof value !== "string") {

        return setting.label + " must be a string.";
      }

      return undefined;
    }

    default: {

      throw new Error("Unsupported setting type: " + String(setting.type) + ".");
    }
  }
}

/**
 * Parses a form value into the appropriate type for a setting, converting from display units to storage units if necessary.
 * @param setting - The setting metadata.
 * @param value - The raw string value from the form (in display units).
 * @returns The parsed value (in storage units).
 */
function parseFormValue(setting: SettingMetadata, value: string): Nullable<boolean | number | string | string[]> {

  /* Host, path, and free-string values pass through the shared data-collection sanitizer, which strips non-printable characters as well as padding at the point
   * submitted data enters the system - a pasted browser path carrying a trailing newline would otherwise be stored verbatim and break the launcher. The value
   * is computed once so the cleared-path check below and the text arm of the switch agree on what was submitted.
   */
  const sanitized = sanitizeString(value);

  // An empty path means autodetect - null is the sentinel the rest of the system reads as unset.
  if((setting.type === "path") && (sanitized === "")) {

    return null;
  }

  switch(setting.type) {

    case "boolean": {

      // Convert string "true" to boolean true, anything else to false.
      return value === "true";
    }

    case "checkboxList": {

      // The hidden input holds a JSON-encoded array of strings. A malformed payload throws here and is not caught
      // per-setting, so it surfaces as a 500 from the route's outer catch rather than a field-level validation error.
      return JSON.parse(value) as string[];
    }

    case "integer":
    case "port": {

      const displayValue = parseFloat(value);

      // Convert from display units to storage units if displayDivisor is set.
      if(setting.displayDivisor) {

        return Math.round(displayValue * setting.displayDivisor);
      }

      return parseInt(value, 10);
    }

    case "float": {

      const displayValue = parseFloat(value);

      // Convert from display units to storage units if displayDivisor is set.
      if(setting.displayDivisor) {

        return displayValue * setting.displayDivisor;
      }

      return displayValue;
    }

    case "host":
    case "path":
    case "string": {

      return sanitized;
    }

    default: {

      throw new Error("Unsupported setting type: " + String(setting.type) + ".");
    }
  }
}

/**
 * Generates the fields of a run of settings, the one per-field loop the General tab and every collapsible section share.
 * @param settings - The settings to render, in order.
 * @param context - The environment overrides and the pending view the page render resolved once.
 * @returns One HTML string per field.
 */
function generateSettingFields(settings: readonly SettingMetadata[], context: SettingsFormContext): Markup[] {

  const defaults = getDefaults();

  // The form shows the saved configuration, the loaded snapshot, rather than the running one. After a save that holds a change for a restart, a page load shows
  // that change, so submitting the page cannot post the running value back over it.
  const saved = getLoadedConfiguration();

  return settings.map((setting) => generateSettingField({

    currentValue: getNestedValue(saved, setting.path),
    defaultValue: getNestedValue(defaults, setting.path),
    disabledReason: (setting.lockoutKey === undefined) ? undefined : LOCKOUT_PROVIDERS[setting.lockoutKey]?.(saved),
    envOverride: context.envOverrides.get(setting.path),
    pending: context.pending.get(setting.path),
    setting
  }));
}

/**
 * Generates the content for the General tab with non-collapsible section headers.
 * @param context - The environment overrides and the pending view the page render resolved once and shares with every section it draws.
 * @returns HTML string for the General tab content.
 */
export function generateSettingsTabContent(context: SettingsFormContext): Markup {

  const sections = getSettingsSections(SETTINGS_TAB.id);
  const tabs = getUITabs();
  const settingsTab = tabs.find((t) => t.id === SETTINGS_TAB.id);
  const lines: Markup[] = [];

  // The panel's lede, its description. The subtab row above the panels holds the one Reset to Defaults for the subtab that shows.
  lines.push(html("<p class=\"settings-panel-description\">", escapeHtml(settingsTab?.description ?? "Configure common options."), "</p>"));

  // Each section under its title, its settings on a card of their own.
  for(const section of sections) {

    lines.push(html("<div class=\"settings-section\">"));
    lines.push(html("<h2 class=\"settings-section-header\">", escapeHtml(section.displayName), "</h2>"));
    lines.push(html("<div class=\"settings-card card\">"));
    lines.push(...generateSettingFields(section.settings, context));
    lines.push(html("</div>"));
    lines.push(html("</div>"));
  }

  return joinMarkup(lines, "\n");
}

/**
 * Generates the content for a collapsible section within the Advanced tab.
 * @param section - The section definition.
 * @param context - The environment overrides and the pending view the page render resolved once and shares with every section it draws.
 * @returns HTML string for the section.
 */
export function generateCollapsibleSection(section: SettingsSection, context: SettingsFormContext): Markup {

  const lines: Markup[] = [];

  /* A section holding a pending setting is opened on the server, so a pending marker is never hidden behind a collapsed header, and nothing on the client has
   * to remember it. The client's stored section state only ever opens a section, so one opened here stays open on load.
   */
  const open = section.settings.some((setting) => context.pending.has(setting.path));

  // The section is a details element, so the browser opens and closes it by its summary, from the keyboard and for find in page, and states whether it is open.
  lines.push(html("<details class=\"advanced-section\" data-section=\"", escapeHtml(section.id), "\"", open ? " open" : "", ">"));

  // The summary is the header, holding the chevron, which the stylesheet draws, then the title and the count.
  lines.push(html("<summary class=\"section-header\">"));
  lines.push(html("<span class=\"section-chevron\" aria-hidden=\"true\"></span>"));
  lines.push(html("<span class=\"section-title\">", escapeHtml(section.displayName), "</span>"));
  lines.push(html("<span class=\"section-count\">(", escapeHtml(formatSettingCount(section.settings.length)), ")</span>"));
  lines.push(html("</summary>"));

  // Section content, which the browser shows while the section is open.
  lines.push(html("<div class=\"section-content\">"));

  // Generate setting fields for this section.
  lines.push(...generateSettingFields(section.settings, context));

  // Close section-content, then the section, in reverse order of the opens above.
  lines.push(html("</div>"));
  lines.push(html("</details>"));

  return joinMarkup(lines, "\n");
}

/**
 * Generates the content for the Advanced tab with collapsible sections.
 * @param context - The environment overrides and the pending view the page render resolved once and shares with every section it draws.
 * @returns HTML string for the Advanced tab content.
 */
export function generateAdvancedTabContent(context: SettingsFormContext): Markup {

  const sections = getSettingsSections(ADVANCED_TAB.id);
  const tabs = getUITabs();
  const advancedTab = tabs.find((t) => t.id === ADVANCED_TAB.id);
  const lines: Markup[] = [];

  // The panel's lede, its description, then every collapsible section on one card.
  lines.push(html("<p class=\"settings-panel-description\">", escapeHtml(advancedTab?.description ?? "Expert tuning options."), "</p>"));
  lines.push(html("<div class=\"advanced-sections card\">"));

  for(const section of sections) {

    lines.push(generateCollapsibleSection(section, context));
  }

  lines.push(html("</div>"));

  return joinMarkup(lines, "\n");
}

/**
 * Generates the config path display for settings.
 * @returns HTML string with config path.
 */
export function generateSettingsFormFooter(): Markup {

  return html("<div class=\"config-path\">Settings file: <code>", escapeHtml(getConfigFilePath()), "</code></div>");
}

/**
 * The keys that name an object's prototype machinery rather than a setting. A document parsed from JSON carries any of them as an ordinary key, and assigning
 * through one reaches a prototype instead of the configuration, so the merge refuses each of them at every level it walks.
 */
const PROTOTYPE_KEYS = new Set<string>([ "__proto__", "constructor", "prototype" ]);

/**
 * Refuses a document key that would reach an object's prototype rather than name a setting. The merge runs inside the save's store mutation, so the refusal
 * writes nothing, and the route answers it as the validation error it is.
 * @param key - The key the merge is about to assign through.
 * @throws ConfigurationRejectedError when the key names prototype machinery.
 */
function refusePrototypeKey(key: string): void {

  if(PROTOTYPE_KEYS.has(key)) {

    throw new ConfigurationRejectedError("The settings document carries the key " + key + ", which is not a setting.");
  }
}

/**
 * Shallow-merges a source config into a target config. Top-level object values are merged one level deep (preserving sibling keys within each category).
 * Non-object values are assigned directly. This is the single merge strategy the settings form save and the config import share. A key that names prototype
 * machinery, at any level the merge walks, is refused before anything is assigned through it.
 * @param target - The existing config to merge into (modified in place).
 * @param source - The new values to merge.
 * @throws ConfigurationRejectedError when the source carries a key that is not a setting.
 */
function mergeConfigValues(target: UserConfig, source: UserConfig): void {

  for(const [ path, value ] of Object.entries(source as Record<string, unknown>)) {

    refusePrototypeKey(path);

    if(isPlainObject(value)) {

      (target as Record<string, unknown>)[path] ??= {};

      for(const [ subPath, subValue ] of Object.entries(value)) {

        refusePrototypeKey(subPath);

        ((target as Record<string, unknown>)[path] as Record<string, unknown>)[subPath] = subValue;
      }
    } else {

      (target as Record<string, unknown>)[path] = value;
    }
  }
}

/**
 * Builds the data envelope of a save response from the save's outcome. The settings save and the import share it, so each answers with the same fields: the
 * restart members the API reference documents, the outcome by setting under changes, and the pending view under pending. changes.applied and
 * changes.nextStream are everything this save's reconcile realized, a value an earlier save introduced and this save's retry realized included, while
 * changes.deferred and changes.rejected are this save's own. pending is the whole view after the save, read here once the save has resolved, and the client
 * replaces its markers from it rather than merging them. Exported so a unit row holds the mapping of every bucket, the next-stream bucket included, which a
 * route reaches only through a setting of that class.
 * @param outcome - The save's apply and restart result.
 * @returns The response data.
 */
export function buildSaveResponseData(outcome: ApplyConfigurationResult): SettingsSaveData {

  const paths = (changes: readonly ConfigChange[]): string[] => changes.map((change) => change.path);

  return {

    activeStreams: outcome.restart?.activeStreams ?? 0,
    changes: {

      applied: paths(outcome.apply.applied),
      deferred: paths(outcome.apply.deferred),
      nextStream: paths(outcome.apply.nextStream),
      rejected: outcome.apply.rejected.map(({ change, reason }) => ({ path: change.path, reason }))
    },
    deferred: outcome.restart?.deferred ?? false,
    pending: Array.from(collectPendingSettings().values()),
    willRestart: outcome.restart?.willRestart ?? false
  };
}

/**
 * Installs all settings-related route handlers on the Express application.
 * @param app - The Express application.
 */
export function setupSettingsRoutes(app: Express): void {

  // POST /config - Save configuration, applying changes live where possible and scheduling a restart only for settings
  // that require one. Returns JSON response.
  app.post("/config", async (req: Request, res: Response): Promise<void> => {

    const body = readRequestBody<Record<string, unknown>>(req, res);

    if(!body) {

      return;
    }

    try {

      const envOverrides = getEnvOverrides();
      const validationErrors: Record<string, string> = {};
      const newConfig: UserConfig = {};

      // Process each setting from the nested JSON structure.
      for(const settings of Object.values(CONFIG_METADATA)) {

        for(const setting of settings) {

          // Skip settings overridden by environment variables.
          if(envOverrides.has(setting.path)) {

            continue;
          }

          // Get the value from the nested JSON body using the setting path.
          const rawValue = getNestedValue(body, setting.path);

          // Skip undefined values (not submitted).
          if(rawValue === undefined) {

            continue;
          }

          // Parse the value (convert from display units to storage units if needed). CONFIG_METADATA-driven form
          // submissions are always primitive-valued at this path, so the cast below is a type-level acknowledgment
          // of that assumption rather than a runtime guarantee over the otherwise-unknown request body.
          const primitive: string | number | boolean = rawValue as string | number | boolean;
          const parsedValue = parseFormValue(setting, String(primitive));

          // Validate the value.
          const validationError = validateSettingValue(setting, parsedValue);

          if(validationError) {

            validationErrors[setting.path] = validationError;

            continue;
          }

          // Add to new config.
          setNestedValue(newConfig as Record<string, unknown>, setting.path, parsedValue);
        }
      }

      // If there are validation errors, return them as JSON.
      if(Object.keys(validationErrors).length > 0) {

        sendFormErrors(res, validationErrors);

        return;
      }

      // Merge form values into the existing config through the validated save. The settings form only manages CONFIG_METADATA fields, but config.json also
      // stores fields managed by separate endpoints (disabledPredefined, serviceOrder, visibleColumns, setupCompleted, channelSortField,
      // channelSortDirection, channelsDvr.host, hdhr.deviceId, etc.). Merging form values into the existing config preserves all non-form fields
      // automatically - no carry-forward list to maintain. The save then reconciles the running configuration against the file: each change takes effect as
      // its reactivity class allows, and a restart is scheduled only when this save holds a restart-class change for one.
      const outcome = await applyConfigurationChange("to apply settings changes", (existing) => {

        mergeConfigValues(existing, newConfig);
      });

      sendSuccess(res, { data: buildSaveResponseData(outcome) satisfies SettingsSave, message: describeConfigurationOutcome(outcome) });
    } catch(error) {

      sendErrorResponse(res, error, "save settings");
    }
  });

  // GET /config/export - Export current configuration as JSON.
  app.get("/config/export", async (_req: Request, res: Response): Promise<void> => {

    try {

      const result = await readConfig();

      res.setHeader("Content-Type", "application/json");
      res.setHeader("Content-Disposition", "attachment; filename=\"" + SETTINGS_EXPORT_FILE_NAME + "\"");
      res.send(stringifySorted(result.config) + "\n");
    } catch(error) {

      sendErrorResponse(res, error, "export settings");
    }
  });

  // POST /config/import - Import configuration from JSON.
  app.post("/config/import", async (req: Request, res: Response): Promise<void> => {

    const importedConfig = readRequestBody<Record<string, unknown>>(req, res);

    if(!importedConfig) {

      return;
    }

    try {

      /* The import clears every setting before it merges the file, so a file holding none of the configuration's categories - an empty object, a channels
       * export, any other wrong file picked at the import - is refused before anything is cleared. A category is a top-level key of DEFAULTS, the
       * configuration's one statement of its shape, so a file holding only the process's own channels fields imports as a file of settings does.
       */
      if(!Object.keys(DEFAULTS).some((category) => Object.hasOwn(importedConfig, category))) {

        sendValidationError(res, "This file holds no PrismCast settings.");

        return;
      }

      // Validate each setting in the imported config.
      const validationErrors: string[] = [];

      for(const [ category, settings ] of Object.entries(CONFIG_METADATA)) {

        const categoryConfig = importedConfig[category];

        if(categoryConfig === undefined) {

          continue;
        }

        if(!isPlainObject(categoryConfig)) {

          validationErrors.push("The " + category + " settings must be an object.");

          continue;
        }

        for(const setting of settings) {

          const value = getNestedValue(importedConfig, setting.path);

          if(value === undefined) {

            continue;
          }

          /* Text values are sanitized where the document enters the system, matching the convention the sibling JSON importers follow - parseServicePack
           * sanitizes the imported pack name, validateImportedChannels sanitizes imported channel fields - for the same reason: hand-assembled JSON carries
           * padding and the occasional null byte. Only values that are already strings are touched, so a mistyped value still reaches the validator unrepaired
           * and is rejected there.
           *
           * The sanitized value is written back into the document because the merge at the end of this handler reads the document. Validating a local copy
           * would validate one value and persist another, which is the divergence this validator exists to close.
           */
          const sanitized = (TEXT_SETTING_TYPES.has(setting.type) && (typeof value === "string")) ? sanitizeString(value) : value;

          if(sanitized !== value) {

            setNestedValue(importedConfig, setting.path, sanitized);
          }

          // Validate the value. Every refusal the validator composes opens with the setting's label, so it is pushed as composed and names the field once.
          const error = validateSettingValue(setting, sanitized);

          if(error) {

            validationErrors.push(error);
          }
        }
      }

      if(validationErrors.length > 0) {

        sendValidationError(res, "A settings file imports only when every setting in it is valid.\n" + validationErrors.join("\n"));

        return;
      }

      /* The file is past every refusal, so from here it is read as a settings document: the upgrade chain and the merge below each read one as the store types
       * it, and the save validates the merged result before anything reaches disk.
       */
      const settingsDocument: UserConfig = importedConfig;

      /* Only a file past the refusals above reaches the upgrade, so a store file with an older version is refused rather than chained. The upgrade state is this
       * install's own, so a document's copy never lands, and a list member that is not an array is no list, so it never lays over the install's. An older document's list
       * arrives in the default order with the prompt owed, so no running process holds the state that orders at boot, and a later list write cannot lose its order to a
       * boot that reads it. An older document carrying no list loses the state the chain stamped, because the merge below leaves the install's list and state as they
       * stand and neither owes anything. A value that reads as no version goes too, so the file keeps its own, because a file stamped with one finds no migration at its
       * next boot.
       */
      if(isPlainObject(settingsDocument.channels)) {

        Reflect.deleteProperty(settingsDocument.channels, "servicesUpgrade");

        if(!Array.isArray(settingsDocument.channels["serviceOrder"])) {

          Reflect.deleteProperty(settingsDocument.channels, "serviceOrder");
        }
      }

      migrateConfigDocument(settingsDocument);

      if(!isSchemaVersion(settingsDocument.schemaVersion)) {

        Reflect.deleteProperty(settingsDocument, "schemaVersion");
      }

      if(settingsDocument.channels?.servicesUpgrade === "order") {

        if(Array.isArray(settingsDocument.channels.serviceOrder)) {

          settingsDocument.channels.serviceOrder = defaultServiceOrder(settingsDocument.channels.serviceOrder);
          settingsDocument.channels.servicesUpgrade = "prompt";
        } else {

          Reflect.deleteProperty(settingsDocument.channels, "servicesUpgrade");
        }
      }

      // Import replaces the user settings layer. CONFIG_METADATA is the SSOT for which fields are user settings (port, timeouts, quality preset, etc.) vs
      // system state (channelsDvr.host, deviceId, disabledPredefined, serviceOrder, etc.). Clearing all CONFIG_METADATA-tracked paths before merging
      // ensures that settings not present in the import file revert to defaults rather than surviving from the previous config. The merge then copies every
      // key the document carries, so a system-state field missing from the document keeps its current value, while one present in the document - as in a
      // file written by the export, which carries the whole configuration - is merged over the current one. The save validates the result before anything
      // reaches disk and reconciles the running configuration against it, the same path every write to the settings takes.
      const outcome = await applyConfigurationChange("after a settings import", (existing) => {

        // Clear all user settings from the existing config, leaving only system state.
        for(const settings of Object.values(CONFIG_METADATA)) {

          for(const setting of settings) {

            const [ categoryKey, fieldKey ] = setting.path.split(".");

            if(!categoryKey || !fieldKey) {

              continue;
            }

            const category = (existing as Record<string, unknown>)[categoryKey];

            if((typeof category === "object") && (category !== null)) {

              Reflect.deleteProperty(category, fieldKey);
            }
          }
        }

        // Apply imported settings on top of the preserved system state.
        mergeConfigValues(existing, settingsDocument);
      });

      sendSuccess(res, { data: buildSaveResponseData(outcome) satisfies SettingsSave, message: describeConfigurationOutcome(outcome) });
    } catch(error) {

      sendErrorResponse(res, error, "import settings");
    }
  });

  // POST /config/restart-now - Force immediate server restart regardless of active streams.
  app.post("/config/restart-now", (_req: Request, res: Response): void => {

    if(!isRunningAsService()) {

      sendValidationError(res, "Cannot restart: not running as a service.");

      return;
    }

    LOG.info("Forced restart requested via API.");

    sendSuccess(res, { message: "Server is restarting..." });

    // A forced restart runs the same exit sequence a scheduled one does, and that sequence's delay lets the success response above reach the client first.
    scheduleRestartExit("after a forced restart request");
  });
}
