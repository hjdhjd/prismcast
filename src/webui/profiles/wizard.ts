/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * wizard.ts: The profile builder wizard: a custom profile's base, its channel selection strategy, its fields and its domains, created new or edited, saved through
 * the Services tab's save queue and, on its Save & Test, tested at once.
 */

import { ACTIONS, actionAttribute } from "../../routes/kit/clientActions.shared.ts";
import { PROFILE_DIALOG_IDS, PROFILE_WIZARD_DATA } from "../../routes/config/profiles.shared.ts";
import { PROFILE_KEY_MAX_LENGTH, PROFILE_KEY_PATTERN } from "../../config/profiles/userProfiles.shared.ts";
import type { ProfileDomain, ProfileSaveBody, ProfileWizardData, ProfileWrite, StoredProfile, TestSelectors, WizardFieldDescriptor }
  from "../../routes/config/profiles.shared.ts";
import type { WizardController, WizardOpenOptions } from "../kit/dialogs/wizard.ts";
import { applyProfilePanel, readProfileListing } from "./panel.ts";
import { attributeOf, elementIn, insertMarkup, pageElement, placeMarkup } from "../kit/dom.ts";
import { escapeHtml, html, joinMarkup } from "../../utils/rules/markup.shared.ts";
import { extractErrorMessage, failedRequestSentence, postJson } from "../kit/answers.ts";
import type { Markup } from "../../utils/rules/markup.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { createWizardController } from "../kit/dialogs/wizard.ts";
import { queueServicesSave } from "../services/saveQueue.ts";
import { readPageData } from "../kit/pageData.ts";
import { registerAction } from "../kit/actions/actionRegistry.ts";
import { runProfileTest } from "./test.ts";
import { showToast } from "../kit/toast.ts";
import { unsavedChangesSentence } from "../kit/dialogs/question.ts";

/* The wizard draws each step from its state and from the registries the server writes into the page: the base profiles by category, the strategies with their
 * fields, and the profile fields, booleans as boxes and text as inputs. Each step's inputs write back into the state as they change, so a step drawn again shows
 * what was entered. An edit starts from the whole stored profile and each domain's whole stored mapping, and a save writes back that copy with only the wizard's
 * rendered fields deleted and set again, so a field the wizard does not render round-trips unchanged and a cleared rendered field is a deletion.
 */

/**
 * One domain the wizard maps to the profile: a listed profile domain, whose whole stored mapping a save writes back as the listing carried it, with the fields
 * the fourth step renders written as their inputs change.
 */
type WizardDomain = Pick<ProfileDomain, "config"> & { -readonly [Field in Exclude<keyof ProfileDomain, "config">]: ProfileDomain[Field] };

/**
 * What the profile wizard keeps while it is open, every field written whole by each open.
 */
interface ProfileWizardState {

  // The builtin profile the custom one extends, empty until one is chosen.
  baseProfile: string;

  // The whole stored profile an edit started from, empty for a new one, which a save writes back with the rendered fields set again.
  readonly baseProfileFields: StoredProfile;

  // The profile's description.
  description: string;

  // The domains mapped to the profile.
  readonly domains: WizardDomain[];

  // The name of the profile an edit opened, or null for a new one.
  readonly editKey: Nullable<string>;

  // Whether the wizard edits a stored profile, whose name it does not change.
  readonly editMode: boolean;

  // The text fields' values, by field id.
  readonly fieldValues: Record<string, string>;

  // The boolean fields that are on, by field id.
  readonly flags: Record<string, true>;

  // The profile's name.
  profileName: string;

  // The chosen strategy's id, none for a profile that names none.
  strategy: string;

  // The chosen strategy's field values by field id, text as its text and an on box as true.
  readonly strategyFields: Record<string, string | true>;
}

// The suffix a selector field's label carries, which the review and the validation's sentence leave out.
const CSS_LABEL_SUFFIX = / \(CSS\)/;

// The wizard's controller, once the wizard has started.
let profileWizard: Nullable<WizardController<ProfileWizardState>> = null;

// The profile wizard's data block, once it has been read.
let wizardData: Nullable<ProfileWizardData> = null;

// What a save of the open wizard's state would have posted as the wizard opened, which its X and Escape compare a save of the state against before they close it.
let openedSave = "";

/**
 * Reads the registries the profile wizard draws its steps from: from the page's data block the first time, and from what that read kept every time after.
 * @returns The registries.
 * @throws An Error naming the block when the page holds none.
 */
function registries(): ProfileWizardData {

  wizardData ??= readPageData(PROFILE_WIZARD_DATA);

  return wizardData;
}

/**
 * Reads the wizard's controller.
 * @returns The controller.
 * @throws An Error when the wizard has not started.
 */
function wizard(): WizardController<ProfileWizardState> {

  if(!profileWizard) {

    throw new Error("The profile wizard has not started.");
  }

  return profileWizard;
}

/**
 * Reads the state of the open wizard, which each open writes whole, so a state holding its domains holds every field.
 * @param state - The controller's state.
 * @returns Whether the state is whole.
 */
function isWhole(state: Partial<ProfileWizardState>): state is ProfileWizardState {

  return state.domains !== undefined;
}

/**
 * Reads the open wizard's state.
 * @returns The state.
 * @throws An Error when the wizard holds no state, as when it is closed.
 */
function openState(): ProfileWizardState {

  const { state } = wizard();

  if(!isWhole(state)) {

    throw new Error("The profile wizard holds no state while it is closed.");
  }

  return state;
}

/**
 * Reads a domain of the open wizard by its row's place.
 * @param state - The wizard's state.
 * @param index - The row's place.
 * @returns The domain.
 * @throws An Error naming the place when the state holds no domain there.
 */
function domainAt(state: ProfileWizardState, index: number): WizardDomain {

  const domain = state.domains[index];

  if(!domain) {

    throw new Error("The profile wizard holds no domain at row " + String(index) + ".");
  }

  return domain;
}

/**
 * Makes a service's tag from its name: lowercase, with everything but letters and digits left out.
 * @param name - The service's name.
 * @returns The tag.
 */
function autoServiceTag(name: string): string {

  return name.toLowerCase().replace(/[^a-z0-9]/g, "");
}

/**
 * Reads a text field's text as a save writes it: trimmed, and nothing for a field that holds only spaces or nothing. A strategy's text fields and the profile's
 * are each read through it, so a field holding only spaces is neither saved nor checked by Save & Test.
 * @param value - The value held for the field.
 * @returns The trimmed text, or undefined for a field that holds no text.
 */
function savedText(value: unknown): string | undefined {

  return (typeof value === "string") ? (value.trim() || undefined) : undefined;
}

/**
 * Reads a strategy field's value as the wizard keeps it: a text field's text as savedText reads it, true for a boolean field that is on, and nothing otherwise.
 * The edit's read of a stored profile, the review, the save and Save & Test each read a strategy field through it, so what one of them keeps the others show,
 * write and check.
 * @param field - The field.
 * @param value - The value held for the field.
 * @returns The text, true, or undefined for a field that holds no value.
 */
function strategyFieldValue(field: WizardFieldDescriptor, value: unknown): string | true | undefined {

  if(field.type === "text") {

    return savedText(value);
  }

  return value ? true : undefined;
}

/**
 * Draws the chosen strategy's fields as the second step shows them in their container, from the wizard's state, so a strategy switched away and back shows what
 * was typed before. A strategy with no fields draws nothing.
 * @param state - The wizard's state.
 * @returns The fields' markup.
 */
function strategyFieldsHtml(state: ProfileWizardState): Markup {

  const strategy = registries().strategies.find((each) => each.id === state.strategy);

  if(!strategy || (strategy.fields.length === 0)) {

    return html();
  }

  const markup: Markup[] = [html("<hr class=\"wizard-divider\">")];

  for(const field of strategy.fields) {

    const value = state.strategyFields[field.id];
    const safeId = escapeHtml(field.id);

    if(field.type === "text") {

      const optional = field.required ? "" : " <span class=\"wizard-label-note\">(optional)</span>";

      markup.push(html("<div class=\"field-group\">"));
      markup.push(html("<label class=\"wizard-label\" for=\"wizard-sf-", safeId, "\">", escapeHtml(field.label), optional, "</label>"));
      markup.push(html("<input type=\"text\" class=\"form-input\" id=\"wizard-sf-", safeId, "\" data-field=\"", safeId, "\" value=\"",
        escapeHtml((typeof value === "string") ? value : ""), "\""));

      if(field.placeholder) {

        markup.push(html(" placeholder=\"", escapeHtml(field.placeholder), "\""));
      }

      markup.push(html(">"));

      if(field.hint) {

        markup.push(html("<div class=\"field-hint\">", escapeHtml(field.hint), "</div>"));
      }

      markup.push(html("</div>"));

      continue;
    }

    markup.push(html("<label class=\"wizard-flag\">"));
    markup.push(html("<input type=\"checkbox\" data-field=\"", safeId, "\"", value ? " checked" : "", " ", actionAttribute("change", ACTIONS.toggleStrategyField), ">"));
    markup.push(html("<div><div class=\"wizard-flag-label\">", escapeHtml(field.label), "</div>"));

    if(field.hint) {

      markup.push(html("<div class=\"wizard-flag-desc\">", escapeHtml(field.hint), "</div>"));
    }

    markup.push(html("</div></label>"));
  }

  return joinMarkup(markup);
}

/**
 * Binds the strategy's text fields a container holds, each by its data-field attribute, to the wizard's strategy field values. The boxes carry their action.
 * @param state - The wizard's state.
 * @param container - The fields' container.
 */
function bindStrategyFields(state: ProfileWizardState, container: HTMLElement): void {

  for(const input of container.querySelectorAll<HTMLInputElement>("input[type=\"text\"][data-field]")) {

    input.addEventListener("input", () => {

      state.strategyFields[attributeOf(input, "data-field")] = input.value;
    });
  }
}

/**
 * Writes a strategy field's box into the open wizard's strategy field values: a checked box sets its field, and an unchecked one leaves it out.
 * @param box - The box.
 */
function toggleStrategyField(box: HTMLInputElement): void {

  const { strategyFields } = openState();

  if(box.checked) {

    strategyFields[attributeOf(box, "data-field")] = true;

    return;
  }

  // eslint-disable-next-line @typescript-eslint/no-dynamic-delete -- An unchecked box leaves its field out of the strategy, as a save then writes it.
  delete strategyFields[attributeOf(box, "data-field")];
}

/**
 * Writes a flag's box into the open wizard's flags: a checked box turns its flag on, and an unchecked one leaves it out.
 * @param box - The box, named for its flag.
 */
function toggleProfileFlag(box: HTMLInputElement): void {

  const { flags } = openState();
  const flag = box.name.replace("flag-", "");

  if(box.checked) {

    flags[flag] = true;

    return;
  }

  // eslint-disable-next-line @typescript-eslint/no-dynamic-delete -- An unchecked box leaves its flag out of the profile, as a save then writes it.
  delete flags[flag];
}

/**
 * Chooses the open wizard's strategy from its radio, and draws the fields of the strategy it chooses in their container and binds them, the radios standing as
 * they are, so the radio a key or a click chose keeps the focus.
 * @param radio - The radio.
 */
function chooseProfileStrategy(radio: HTMLInputElement): void {

  const state = openState();
  const fields = pageElement("#wizard-strategy-fields", HTMLElement);

  state.strategy = radio.value;
  placeMarkup(fields, strategyFieldsHtml(state));
  bindStrategyFields(state, fields);
}

/**
 * Draws one domain row of the fourth step, its inputs holding the domain's values.
 * @param domain - The domain.
 * @param index - The row's place.
 * @returns The row's markup.
 */
function domainRowHtml(domain: WizardDomain, index: number): Markup {

  const markup: Markup[] = [html("<div class=\"wizard-domain-row\" data-domain-idx=\"", index, "\">")];

  markup.push(html("<div class=\"field-group\">"));
  markup.push(html("<label class=\"wizard-label\">Domain</label>"));
  markup.push(html("<input type=\"text\" class=\"form-input domain-input\" value=\"", escapeHtml(domain.domain), "\" placeholder=\"e.g., watch.sling.com\">"));
  markup.push(html("</div>"));
  markup.push(html("<div class=\"field-group\">"));
  markup.push(html("<label class=\"wizard-label\">Service Name</label>"));
  markup.push(html("<input type=\"text\" class=\"form-input provider-input\" value=\"", escapeHtml(domain.service), "\" placeholder=\"e.g., Sling TV\">"));
  markup.push(html("</div>"));
  markup.push(html("<div class=\"field-group\">"));
  markup.push(html("<label class=\"wizard-label\">Service Tag <span class=\"wizard-label-note\">(auto-filled)</span></label>"));
  markup.push(html("<input type=\"text\" class=\"form-input provider-tag-input\" value=\"", escapeHtml(domain.serviceTag), "\" placeholder=\"auto-generated\">"));
  markup.push(html("<div class=\"field-hint\">Identifier for the service on your list. Auto-generated from the service name.</div>"));
  markup.push(html("</div>"));
  markup.push(html("<div class=\"field-group\">"));
  markup.push(html("<label class=\"wizard-label\">Icon Address <span class=\"wizard-label-note\">(optional)</span></label>"));
  markup.push(html("<input type=\"text\" class=\"form-input icon-url-input\" value=\"", escapeHtml(domain.iconUrl),
    "\" placeholder=\"e.g., https://example.com/icon.png\">"));
  markup.push(html("<div class=\"field-hint\">The address of an icon for the service, which PrismCast shows in place of guessing one from the domain.</div>"));
  markup.push(html("</div>"));

  return html(joinMarkup(markup), "</div>");
}

/**
 * Binds a domain row's inputs to its domain, the service name filling in the service tag as it is typed.
 * @param row - The row.
 * @param domain - The domain.
 */
function bindDomainRow(row: Element, domain: WizardDomain): void {

  const domainInput = elementIn(row, ".domain-input", HTMLInputElement);
  const serviceInput = elementIn(row, ".provider-input", HTMLInputElement);
  const tagInput = elementIn(row, ".provider-tag-input", HTMLInputElement);
  const iconInput = elementIn(row, ".icon-url-input", HTMLInputElement);

  domainInput.addEventListener("input", () => {

    domain.domain = domainInput.value;
  });

  serviceInput.addEventListener("input", () => {

    const tag = autoServiceTag(serviceInput.value);

    domain.service = serviceInput.value;
    domain.serviceTag = tag;
    tagInput.value = tag;
  });

  tagInput.addEventListener("input", () => {

    domain.serviceTag = tagInput.value;
  });

  iconInput.addEventListener("input", () => {

    domain.iconUrl = iconInput.value;
  });
}

/**
 * Adds another domain row to the fourth step: the new domain's row goes in ahead of the add button and binds its own inputs, so the button and the rows before it
 * stand as they are, and the button keeps the focus its press left on it.
 */
function addWizardDomain(): void {

  const state = openState();
  const domain: WizardDomain = { config: {}, domain: "", iconUrl: "", service: "", serviceTag: "" };
  const addButton = pageElement("#wizard-add-domain-btn", HTMLElement);

  const index = state.domains.push(domain) - 1;

  insertMarkup(addButton, "beforebegin", domainRowHtml(domain, index));
  bindDomainRow(pageElement(".wizard-domain-row[data-domain-idx=\"" + String(index) + "\"]", HTMLElement), domain);
}

/**
 * Binds the text inputs a step drew to the wizard's state, each by the input event the dispatcher does not carry. Each input lives and ends with the step's
 * content, which the next render replaces. The radios, the boxes and the add button carry their actions.
 * @param state - The wizard's state.
 */
function attachProfileHandlers(state: ProfileWizardState): void {

  // The first step: the profile's name.
  const nameInput = document.getElementById("wizard-profile-name");

  if(nameInput instanceof HTMLInputElement) {

    nameInput.addEventListener("input", () => {

      state.profileName = nameInput.value;
    });
  }

  // The second step: the chosen strategy's text fields.
  const strategyFields = document.getElementById("wizard-strategy-fields");

  if(strategyFields) {

    bindStrategyFields(state, strategyFields);
  }

  // The third step: the text fields' inputs, each bound by its field's id.
  for(const input of document.querySelectorAll<HTMLInputElement>(".wizard-field-input[data-field-id]")) {

    input.addEventListener("input", () => {

      state.fieldValues[attributeOf(input, "data-field-id")] = input.value;
    });
  }

  // The fourth step: each domain row.
  for(const [ index, row ] of Array.from(document.querySelectorAll(".wizard-domain-row")).entries()) {

    bindDomainRow(row, domainAt(state, index));
  }

  // The fifth step: the description.
  const description = document.getElementById("wizard-description");

  if(description instanceof HTMLTextAreaElement) {

    description.addEventListener("input", () => {

      state.description = description.value;
    });
  }
}

/**
 * Draws the first step: the profile's name, read only for an edit, and the builtin profiles it may extend, by category, leaving out the profile an edit opened.
 * @param state - The wizard's state.
 * @returns The step's markup.
 */
function baseStepHtml(state: ProfileWizardState): Markup {

  const { categories, profiles } = registries();
  const markup: Markup[] = [html("<div class=\"field-group\">")];

  markup.push(html("<label class=\"wizard-label\" for=\"wizard-profile-name\">Profile Name</label>"));
  markup.push(html("<input type=\"text\" class=\"form-input\" id=\"wizard-profile-name\" value=\"", escapeHtml(state.profileName), "\" placeholder=\"e.g., myService\"",
    state.editMode ? " readonly" : "", ">"));
  markup.push(html("<div class=\"field-hint\">", state.editMode ? "Profile name cannot be changed." : "Unique identifier. Letters, numbers, and hyphens only.",
    "</div>"));
  markup.push(html("</div>"));
  markup.push(html("<label class=\"wizard-label\">Base Profile</label>"));

  for(const category of categories) {

    const options = (profiles[category.key] ?? []).filter((option) => !state.editMode || (option.name !== state.editKey));

    if(options.length === 0) {

      continue;
    }

    markup.push(html("<div class=\"wizard-profile-category\">"));
    markup.push(html("<h4>", escapeHtml(category.title), "</h4>"));

    if(category.description) {

      markup.push(html("<div class=\"wizard-category-desc\">", escapeHtml(category.description), "</div>"));
    }

    for(const option of options) {

      markup.push(html("<label class=\"wizard-profile-option\">"));
      markup.push(html("<input type=\"radio\" name=\"baseProfile\" value=\"", escapeHtml(option.name), "\"", (state.baseProfile === option.name) ? " checked" : "",
        " ", actionAttribute("change", ACTIONS.chooseBaseProfile), ">"));
      markup.push(html("<div><div class=\"profile-option-name\">", escapeHtml(option.name),
        option.summary ? html(" <span class=\"profile-option-summary\">(", escapeHtml(option.summary), ")</span>") : "", "</div>"));
      markup.push(html("<div class=\"profile-option-desc\">", escapeHtml(option.description), "</div></div>"));
      markup.push(html("</label>"));
    }

    markup.push(html("</div>"));
  }

  return joinMarkup(markup);
}

/**
 * Draws the second step: each strategy, then the chosen strategy's fields in a container of their own, which a strategy's change draws again alone.
 * @param state - The wizard's state.
 * @returns The step's markup.
 */
function strategyStepHtml(state: ProfileWizardState): Markup {

  const markup: Markup[] = [html("<label class=\"wizard-label\">Channel Selection Strategy</label>")];

  for(const strategy of registries().strategies) {

    markup.push(html("<label class=\"wizard-strategy-option\">"));
    markup.push(html("<input type=\"radio\" name=\"strategy\" value=\"", escapeHtml(strategy.id), "\"", (state.strategy === strategy.id) ? " checked" : "",
      " ", actionAttribute("change", ACTIONS.chooseProfileStrategy), ">"));
    markup.push(html("<div><div class=\"wizard-strategy-label\">", escapeHtml(strategy.name), "</div>"));
    markup.push(html("<div class=\"wizard-strategy-desc\">", escapeHtml(strategy.description), "</div></div>"));
    markup.push(html("</label>"));
  }

  return html(joinMarkup(markup), "<div id=\"wizard-strategy-fields\">", strategyFieldsHtml(state), "</div>");
}

/**
 * Draws the third step: the boolean fields as boxes described by their descriptions, then the text fields as inputs described by their hints.
 * @param state - The wizard's state.
 * @returns The step's markup.
 */
function fieldsStepHtml(state: ProfileWizardState): Markup {

  const { fields } = registries();
  const markup: Markup[] = [html("<label class=\"wizard-label\">Profile Flags</label>")];

  markup.push(html("<div class=\"field-hint\">These override the base profile. Only change what differs from ", escapeHtml(state.baseProfile), ".</div>"));

  for(const field of fields.filter((each) => each.type === "boolean")) {

    markup.push(html("<label class=\"wizard-flag\">"));
    markup.push(html("<input type=\"checkbox\" name=\"flag-", escapeHtml(field.id), "\"", state.flags[field.id] ? " checked" : "", " ",
      actionAttribute("change", ACTIONS.toggleProfileFlag), ">"));
    markup.push(html("<div><div class=\"wizard-flag-label\">", escapeHtml(field.label), "</div>"));
    markup.push(html("<div class=\"wizard-flag-desc\">", escapeHtml(String(field.description)), "</div></div>"));
    markup.push(html("</label>"));
  }

  for(const field of fields.filter((each) => each.type === "text")) {

    const safeId = escapeHtml(field.id);

    markup.push(html("<div class=\"field-group wizard-flag-field\">"));
    markup.push(html("<label class=\"wizard-label\" for=\"wizard-field-", safeId, "\">", escapeHtml(field.label),
      " <span class=\"wizard-label-note\">(optional)</span></label>"));
    markup.push(html("<input type=\"text\" class=\"form-input wizard-field-input\" data-field-id=\"", safeId, "\" id=\"wizard-field-", safeId, "\" value=\"",
      escapeHtml(state.fieldValues[field.id] ?? ""), "\" placeholder=\"", escapeHtml(field.placeholder ?? ""), "\">"));
    markup.push(html("<div class=\"field-hint\">", escapeHtml(field.hint ?? ""), "</div>"));
    markup.push(html("</div>"));
  }

  return joinMarkup(markup);
}

/**
 * Draws the fifth step: the profile reviewed as a table, then its description.
 * @param state - The wizard's state.
 * @returns The step's markup.
 */
function reviewStepHtml(state: ProfileWizardState): Markup {

  const { fields, strategies } = registries();

  // The review lists the domains and services of the mappings a save writes, so a trimmed service, a blank row the save passes over and a row a later row naming
  // the same domain replaces each read as the save writes them.
  const mappings = domainsToSave(state);
  const domainList = joinMarkup(Object.keys(mappings).map((domain) => escapeHtml(domain)), ", ");
  const serviceList = joinMarkup(Object.values(mappings).flatMap((entry) => (typeof entry["service"] === "string") ? [escapeHtml(entry["service"])] : []), ", ");
  const markup: Markup[] = [html("<label class=\"wizard-label\">Review</label>")];

  markup.push(html("<table class=\"wizard-review-table\">"));
  markup.push(html("<tr><td>Profile</td><td>", escapeHtml(state.profileName), "</td></tr>"));
  markup.push(html("<tr><td>Extends</td><td>", escapeHtml(state.baseProfile), "</td></tr>"));
  markup.push(html("<tr><td>Strategy</td><td>", escapeHtml(state.strategy), "</td></tr>"));
  markup.push(html("<tr><td>Domain(s)</td><td>", domainList || "none", "</td></tr>"));
  markup.push(html("<tr><td>Service</td><td>", serviceList || "none", "</td></tr>"));

  const strategy = (state.strategy === "none") ? undefined : strategies.find((each) => each.id === state.strategy);

  for(const field of strategy?.fields ?? []) {

    const value = strategyFieldValue(field, state.strategyFields[field.id]);

    if(typeof value === "string") {

      markup.push(html("<tr><td>", escapeHtml(field.label.replace(CSS_LABEL_SUFFIX, "")), "</td><td><code>", escapeHtml(value), "</code></td></tr>"));
    } else if(value) {

      markup.push(html("<tr><td>", escapeHtml(field.label), "</td><td>Yes</td></tr>"));
    }
  }

  const flagNames = Object.keys(state.flags).filter((flag) => state.flags[flag]);

  if(flagNames.length > 0) {

    markup.push(html("<tr><td>Flags</td><td>", escapeHtml(flagNames.join(", ")), "</td></tr>"));
  }

  for(const field of fields.filter((each) => each.type === "text")) {

    const value = savedText(state.fieldValues[field.id]);

    if(value !== undefined) {

      markup.push(html("<tr><td>", escapeHtml(field.label.replace(CSS_LABEL_SUFFIX, "")), "</td><td><code>", escapeHtml(value), "</code></td></tr>"));
    }
  }

  markup.push(html("</table>"));
  markup.push(html("<div class=\"field-group wizard-review-field\">"));
  markup.push(html("<label class=\"wizard-label\" for=\"wizard-description\">Description <span class=\"wizard-label-note\">(optional)</span></label>"));
  markup.push(html("<textarea class=\"form-input\" id=\"wizard-description\" placeholder=\"Optional description for documentation.\">", escapeHtml(state.description),
    "</textarea>"));

  return html(joinMarkup(markup), "</div>");
}

/**
 * Draws a step of the wizard into its content, with the navigation each step shows, Save and Save & Test on the last step the server rendered and Next before it,
 * and binds the step's inputs.
 * @param step - The step.
 */
function renderProfileStep(step: number): void {

  const controller = wizard();
  const state = openState();
  const content = pageElement("#" + PROFILE_DIALOG_IDS.wizard.content, HTMLElement);
  const last = controller.getStepCount();
  const { back, next, save, saveTest } = PROFILE_DIALOG_IDS.wizard;

  for(const [ id, shown ] of [ [ back, step > 1 ], [ next, step < last ], [ save, step === last ], [ saveTest, step === last ] ] as const) {

    if(shown) {

      controller.show(id);
    } else {

      controller.hide(id);
    }
  }

  switch(step) {

    case 1: {

      placeMarkup(content, baseStepHtml(state));

      break;
    }

    case 2: {

      placeMarkup(content, strategyStepHtml(state));

      break;
    }

    case 3: {

      placeMarkup(content, fieldsStepHtml(state));

      break;
    }

    case 4: {

      placeMarkup(content, html("<label class=\"wizard-label\">Domain Mapping</label>",
        "<div class=\"field-hint\">Map a streaming site domain to this profile.</div>",
        joinMarkup(state.domains.map((domain, index) => domainRowHtml(domain, index))),
        "<button type=\"button\" class=\"btn-link wizard-add-domain\" id=\"wizard-add-domain-btn\" ", actionAttribute("click", ACTIONS.addWizardDomain),
        ">+ Add another domain</button>"));

      break;
    }

    case 5: {

      placeMarkup(content, reviewStepHtml(state));

      break;
    }

    default: {

      content.replaceChildren();
    }
  }

  attachProfileHandlers(state);
}

/**
 * Validates a step before the wizard advances from it: a new profile's name and every profile's base on the first, the chosen strategy's required fields on the
 * second, and a domain on the fourth.
 * @param step - The step.
 * @returns The step's error sentence, or the empty string when it may advance.
 */
function validateProfileStep(step: number): string {

  const state = openState();

  switch(step) {

    case 1: {

      if(!state.editMode) {

        if(!state.profileName.trim()) {

          return "Profile name is required.";
        }

        if(!PROFILE_KEY_PATTERN.test(state.profileName)) {

          return "Must start with a letter, contain only letters, numbers, and hyphens, and not end with a hyphen.";
        }

        if(state.profileName.length > PROFILE_KEY_MAX_LENGTH) {

          return "Profile name must be " + String(PROFILE_KEY_MAX_LENGTH) + " characters or less.";
        }
      }

      return state.baseProfile ? "" : "Select a base profile.";
    }

    case 2: {

      const strategy = registries().strategies.find((each) => each.id === state.strategy);
      const missing = strategy?.fields.find((field) => field.required && (field.type === "text") && !savedText(state.strategyFields[field.id]));

      return (strategy && missing) ? missing.label.replace(CSS_LABEL_SUFFIX, "") + " is required for the " + strategy.name + " strategy." : "";
    }

    case 4: {

      return state.domains.map(savedDomainOf).some(Boolean) ? "" : "At least one domain is required.";
    }

    default: {

      return "";
    }
  }
}

// Opens the wizard over a state, reading what a save of it would post as it opens.
function openOver(state: ProfileWizardState, options: WizardOpenOptions): void {

  const controller = wizard();

  controller.state = state;
  openedSave = JSON.stringify(saveBodyOf(state));
  controller.open(options);
}

/**
 * Opens the wizard for a new profile, its state starting empty with one empty domain.
 * @param opener - The control the wizard's close gives the focus back to.
 */
export function openWizard(opener?: HTMLElement): void {

  openOver({

    baseProfile: "",
    baseProfileFields: {},
    description: "",
    domains: [{ config: {}, domain: "", iconUrl: "", service: "", serviceTag: "" }],
    editKey: null,
    editMode: false,
    fieldValues: {},
    flags: {},
    profileName: "",
    strategy: "none",
    strategyFields: {}
  }, { opener, title: "New Service Profile" });
}

/**
 * Opens the wizard over a stored custom profile, read afresh from the profiles route: its rendered fields read into the state, booleans that are on and text that
 * is not empty, and the whole stored profile and each domain's whole mapping kept, so a save writes every field the wizard does not render back unchanged. The
 * stored profile has filled every step, so the wizard opens with each step counted as visited, up to the last the server rendered.
 * @param key - The profile's name.
 * @param opener - The control the wizard's close gives the focus back to.
 */
export async function editUserProfile(key: string, opener?: HTMLElement): Promise<void> {

  const answer = await readProfileListing();

  if(!answer) {

    return;
  }

  const match = answer.profiles.find((summary) => summary.key === key);

  if(!match) {

    showToast("Profile not found.", { type: "error" });

    return;
  }

  const { fields, strategies } = registries();
  const profile = match.profile;
  const selection = profile.channelSelection ?? {};
  // eslint-disable-next-line @typescript-eslint/prefer-nullish-coalescing -- An empty strategy names none, so the profile reads as naming none as it does with none.
  const strategyId = selection.strategy || "none";
  const strategyFields: Record<string, string | true> = {};
  const flags: Record<string, true> = {};
  const fieldValues: Record<string, string> = {};

  for(const field of strategies.find((each) => each.id === strategyId)?.fields ?? []) {

    const value = strategyFieldValue(field, selection[field.id]);

    if(value !== undefined) {

      strategyFields[field.id] = value;
    }
  }

  // The rendered profile fields read only when set, a boolean that is on and text that is not empty, so a rendered field stored as false or empty reads as unset,
  // and every field the wizard does not render survives through the stored profile the save starts from.
  for(const field of fields) {

    const value = profile[field.id];

    if(field.type === "boolean") {

      if(value) {

        flags[field.id] = true;
      }
    } else if((typeof value === "string") && value) {

      fieldValues[field.id] = value;
    }
  }

  openOver({

    baseProfile: profile.extends ?? "",
    baseProfileFields: profile,
    description: profile.description ?? "",
    domains: (match.domains.length > 0) ? match.domains.map((domain) => ({ ...domain })) : [{ config: {}, domain: "", iconUrl: "", service: "", serviceTag: "" }],
    editKey: key,
    editMode: true,
    fieldValues,
    flags,
    profileName: key,
    strategy: strategyId,
    strategyFields
  }, { highestStep: wizard().getStepCount(), opener, title: "Edit Service Profile" });
}

/**
 * Builds the profile a save writes: a copy of the stored profile an edit started from, empty for a new one, with the wizard's rendered fields deleted and set
 * again, so a field the wizard does not render round-trips and a cleared rendered field is a deletion. The channel selection is rebuilt from the stored one less the
 * chosen strategy's rendered fields, so its unrendered fields stay; every wizard strategy renders the same field ids, so a strategy switch leaves no rendered value
 * behind. A profile naming no strategy writes no channel selection, because its fields would configure a strategy the user removed.
 * @param state - The wizard's state.
 * @returns The profile.
 */
function profileToSave(state: ProfileWizardState): Record<string, unknown> {

  const { fields, strategies } = registries();
  const profile: Record<string, unknown> = { ...state.baseProfileFields };

  for(const id of [ ...fields.map((field) => field.id), "extends", "description", "channelSelection" ]) {

    // eslint-disable-next-line @typescript-eslint/no-dynamic-delete -- The rendered fields are deleted by their ids, so each is set again only when it holds a value.
    delete profile[id];
  }

  profile["extends"] = state.baseProfile;

  if(state.strategy !== "none") {

    const strategy = strategies.find((each) => each.id === state.strategy);
    const selection: Record<string, unknown> = { ...state.baseProfileFields.channelSelection };

    for(const field of strategy?.fields ?? []) {

      // eslint-disable-next-line @typescript-eslint/no-dynamic-delete -- The chosen strategy's rendered fields are deleted by their ids, then set again from the state.
      delete selection[field.id];
    }

    selection["strategy"] = state.strategy;

    for(const field of strategy?.fields ?? []) {

      const value = strategyFieldValue(field, state.strategyFields[field.id]);

      if(value !== undefined) {

        selection[field.id] = value;
      }
    }

    profile["channelSelection"] = selection;
  }

  for(const field of fields) {

    if(field.type === "boolean") {

      if(state.flags[field.id]) {

        profile[field.id] = true;
      }

      continue;
    }

    const text = savedText(state.fieldValues[field.id]);

    if(text !== undefined) {

      profile[field.id] = text;
    }
  }

  if(state.description) {

    profile["description"] = state.description;
  }

  return profile;
}

// Reads the domain a row saves under: its text trimmed, the empty string for a row a save passes over. A save, Save & Test's test and the domain step's check
// each read a row's domain here, so the test opens the first domain the save writes and the check asks for a domain until a save would write one.
function savedDomainOf(row: WizardDomain): string {

  return row.domain.trim();
}

/**
 * Builds the domain mappings a save writes: each domain the wizard names, its whole stored mapping kept with the profile's name and the rendered fields set again,
 * a cleared one deleted. A domain renamed in its row carries its mapping to the new name, and a row naming a domain an earlier row names replaces that row's
 * mapping. A save posts these mappings and the review step lists their domains and services, so the review reads what the save writes.
 * @param state - The wizard's state.
 * @returns The mappings, by domain.
 */
function domainsToSave(state: ProfileWizardState): Record<string, Record<string, unknown>> {

  const domains: Record<string, Record<string, unknown>> = {};

  for(const domain of state.domains) {

    const saved = savedDomainOf(domain);

    if(!saved) {

      continue;
    }

    const entry: Record<string, unknown> = { ...domain.config, profile: state.profileName };

    for(const [ field, value ] of [ [ "service", domain.service ], [ "serviceTag", domain.serviceTag ], [ "iconUrl", domain.iconUrl ] ] as const) {

      if(value.trim()) {

        entry[field] = value.trim();
      } else {

        // eslint-disable-next-line @typescript-eslint/no-dynamic-delete -- A cleared rendered field is a deletion from the stored mapping.
        delete entry[field];
      }
    }

    domains[saved] = entry;
  }

  return domains;
}

// Builds what a save of a wizard's state posts.
function saveBodyOf(state: ProfileWizardState): ProfileSaveBody {

  return { domains: domainsToSave(state), key: state.profileName, profile: profileToSave(state) };
}

// Reads the sentence the wizard's X and Escape ask Discard Changes? with while a save would post something other than what it would have posted as the wizard opened,
// or null while it would not, so a field typed and cleared again, which a save writes as it was, loses nothing.
function unsavedProfileSentence(): Nullable<string> {

  const state = openState();

  if(JSON.stringify(saveBodyOf(state)) === openedSave) {

    return null;
  }

  return (state.editKey === null) ? "Your new profile has not been saved." : unsavedChangesSentence(state.editKey);
}

/**
 * Reads the selectors a test of a wizard's profile checks: each field the server flags as a selector, the chosen strategy's and then the profile's, its text read
 * as the save writes it, so the test checks exactly the selectors a save of the state keeps. Only the chosen strategy's fields are read.
 * @param state - The wizard's state.
 * @returns The selectors.
 */
function testSelectorsOf(state: ProfileWizardState): TestSelectors {

  const { fields, strategies } = registries();
  const strategy = strategies.find((each) => each.id === state.strategy);
  const selectors: Record<string, string> = {};

  for(const field of (strategy?.fields ?? []).filter((each) => each.selector)) {

    const value = strategyFieldValue(field, state.strategyFields[field.id]);

    if(typeof value === "string") {

      selectors[field.id] = value;
    }
  }

  for(const field of fields.filter((each) => each.selector)) {

    const value = savedText(state.fieldValues[field.id]);

    if(value !== undefined) {

      selectors[field.id] = value;
    }
  }

  return selectors;
}

/**
 * Starts a test of a wizard's profile at a site, checking the selectors its strategy and its fields name.
 * @param url - The site's address or domain.
 * @param state - The wizard's state the test reads, the open wizard's when absent.
 */
export async function startProfileTest(url: string, state: ProfileWizardState = openState()): Promise<void> {

  await runProfileTest(url, testSelectorsOf(state));
}

/**
 * Saves the open wizard's profile and its domain mappings through the Services tab's save queue, because the answer places the Services panel. Concurrent edits of
 * one profile resolve last save wins, as the server replaces the whole profile. A save that lands closes the wizard, says so in a toast, as every dialog's save
 * does, and, for Save & Test, tests the profile at the first domain the save writes.
 * @param andTest - Whether the save tests the profile once it lands.
 */
export async function saveProfile(andTest: boolean): Promise<void> {

  const state = openState();
  const body = saveBodyOf(state);

  await queueServicesSave<ProfileWrite>({

    fail: (error) => {

      wizard().setError(failedRequestSentence("Request failed", error));
    },
    land: (answer) => {

      wizard().close();
      applyProfilePanel(answer);
      showToast("Profile '" + answer.key + "' saved.", { type: "success" });

      // Save & Test tests the state this save captured as it began, which the close leaves whole, since the close gives the wizard a new state of its own. The
      // test opens the first domain the save wrote, and a save writing none tests nothing.
      const first = state.domains.map(savedDomainOf).find(Boolean);

      if(andTest && first) {

        void startProfileTest(first, state);
      }
    },
    post: async (options) => postJson<ProfileWrite>("/config/profiles", body, options),
    refuse: (answer) => {

      wizard().setError(extractErrorMessage(answer, "Failed to save profile."));
    }
  });
}

/**
 * Starts the profile wizard: its controller over the wizard's modal, and the actions of New Profile, a row's Edit, the wizard's radios, boxes and add button, and
 * its Save and Save & Test.
 * @param signal - The page's signal, which owns the wizard's Back, Next and close listeners.
 */
export function startProfileWizard(signal: AbortSignal): void {

  profileWizard = createWizardController<ProfileWizardState>({

    errorId: PROFILE_DIALOG_IDS.wizard.error,
    modalId: PROFILE_DIALOG_IDS.wizard.dialog,
    onRender: renderProfileStep,
    onValidate: validateProfileStep,
    signal,
    titleId: PROFILE_DIALOG_IDS.wizard.title,
    unsavedSentence: unsavedProfileSentence
  });

  registerAction(ACTIONS.addWizardDomain, () => {

    addWizardDomain();
  });

  registerAction(ACTIONS.chooseBaseProfile, (target) => {

    if(target instanceof HTMLInputElement) {

      openState().baseProfile = target.value;
    }
  });

  registerAction(ACTIONS.chooseProfileStrategy, (target) => {

    if(target instanceof HTMLInputElement) {

      chooseProfileStrategy(target);
    }
  });

  registerAction(ACTIONS.editUserProfile, (target) => {

    void editUserProfile(attributeOf(target, "data-profile-key"), target);
  });

  registerAction(ACTIONS.openWizard, (target) => {

    openWizard(target);
  });

  registerAction(ACTIONS.saveProfile, (target) => {

    void saveProfile(target.getAttribute("data-with-test") === "true");
  });

  registerAction(ACTIONS.toggleProfileFlag, (target) => {

    if(target instanceof HTMLInputElement) {

      toggleProfileFlag(target);
    }
  });

  registerAction(ACTIONS.toggleStrategyField, (target) => {

    if(target instanceof HTMLInputElement) {

      toggleStrategyField(target);
    }
  });
}
