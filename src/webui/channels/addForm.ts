/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * addForm.ts: The add channel form: its open and close, the service pills that fill its address, its advanced fields, the hints its address raises, the station ID
 * its selector fills, and the profile reference it and the channel editor show.
 */
import { attributeOf, elementIn, pageElement } from "../kit/dom.ts";
import { selectorData, updateSelectorSuggestions } from "./suggestions.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import { channelTable } from "../kit/channelTable.ts";
import { escapeHtml } from "../../utils/markup.shared.ts";
import { plural } from "../kit/words.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { setDisclosure } from "../kit/controls.ts";

// The add form's advanced fields toggle.
const ADVANCED_TOGGLE = ".advanced-toggle[data-advanced-id=\"add-advanced\"]";

/**
 * Selects a service pill in the add form. A press on an inactive pill highlights it, fills the address, sets the profile to autodetect, disabled, and opens the
 * advanced fields, because a service channel needs its channel selector. A press on the active pill deselects it, clears the address, and enables the profile
 * again for an address the user enters.
 * @param button - The pill.
 */
export function selectServicePill(button: HTMLElement): void {

  const wasActive = button.classList.contains("active");

  for(const pill of button.parentElement?.querySelectorAll(".provider-pill") ?? []) {

    pill.classList.remove("active");
  }

  if(!wasActive) {

    button.classList.add("active");
  }

  const urlInput = document.getElementById("add-url");

  if(urlInput instanceof HTMLInputElement) {

    urlInput.value = wasActive ? "" : (button.getAttribute("data-url") ?? "");
    urlInput.dispatchEvent(new Event("input", { bubbles: true }));
  }

  const profileSelect = document.getElementById("add-profile");

  if(profileSelect instanceof HTMLSelectElement) {

    if(!wasActive) {

      profileSelect.value = "";
    }

    profileSelect.disabled = !wasActive;
  }

  const advancedToggle = document.querySelector<HTMLElement>(ADVANCED_TOGGLE);

  if(!wasActive && advancedToggle) {

    setAdvancedFields(advancedToggle, true);
  }
}

/**
 * Shows the add form as the Manage Channels menu's Add Channel does. A key's choice, a press whose detail reads 0, gives the form's first control that is neither
 * hidden nor disabled the focus, scrolling the form into view, and lands after the item's close has given the focus to the Manage Channels button. A mouse's choice
 * moves no focus.
 * @param event - The press.
 */
function showAddChannelForm(event: Event): void {

  const addForm = pageElement("#add-channel-form", HTMLElement);

  addForm.style.display = "block";

  if(!("detail" in event) || (event.detail !== 0)) {

    return;
  }

  Array.from(elementIn(addForm, "form", HTMLFormElement).elements).find((control): control is HTMLElement => (control instanceof HTMLElement) &&
    (!("type" in control) || (control.type !== "hidden")) && !(("disabled" in control) && (control.disabled === true)))?.focus({ preventScroll: false });
}

// Hide the add form as its Cancel and its Escape do, leaving what it holds for its next open. A form that held the focus gives it to the Manage Channels button,
// whose menu opens the form, as the channel editor gives it to the control that opened it.
function hideAddChannelForm(): void {

  const addForm = pageElement("#add-channel-form", HTMLElement);
  const focused = addForm.contains(document.activeElement);

  addForm.style.display = "none";

  if(focused) {

    document.getElementById("manage-channels-btn")?.focus();
  }
}

/**
 * Closes the add form as its Cancel does, then resets every field and the service pills' selection.
 */
export function hideAddForm(): void {

  const addForm = document.getElementById("add-channel-form");

  if(!addForm) {

    return;
  }

  hideAddChannelForm();
  elementIn(addForm, "form", HTMLFormElement).reset();

  for(const pill of addForm.querySelectorAll(".provider-pill")) {

    pill.classList.remove("active");
  }

  const profileSelect = addForm.querySelector("#add-profile");

  if(profileSelect instanceof HTMLSelectElement) {

    profileSelect.disabled = false;
  }
}

// Open or close the add form's advanced fields, its toggle's label and aria-expanded following. The toggle's press flips them through this, and a service pill opens
// them through this.
function setAdvancedFields(toggle: HTMLElement, open: boolean): void {

  setDisclosure(pageElement("#" + attributeOf(toggle, "data-advanced-id"), HTMLElement), { button: toggle, open, openClass: "show" });
  toggle.textContent = open ? "Hide Advanced Options" : "Show Advanced Options";
}

/**
 * Shows or hides the profile reference. A link in the channel editor shows the one panel beside itself, because the page behind the dialog is out of reach, and a
 * press on the link it already sits beside closes it, as the panel's own close button and the add form's link do wherever it stands.
 * @param control - The link or the close button.
 */
export function toggleProfileReference(control: Element): void {

  const reference = document.getElementById("profile-reference");

  if(!reference) {

    return;
  }

  const hint = control.closest("#channel-editor .hint");
  const isOpen = reference.style.display !== "none";

  if(hint && !(isOpen && (hint.nextElementSibling === reference))) {

    channelTable.showProfileReferenceAt(hint);

    return;
  }

  reference.style.display = isOpen ? "none" : "block";
}

/* Follow the address the user types: the selector suggestions it names, the active pill deselected once the address reads other than its, which means the user has
 * overridden the fill, with the profile enabled again since an address the user enters may need a custom profile, and the predefined channels on the address's
 * site named in a hint with the way to Browse them, which extends the form's other readings of its address, the selector suggestions and the station ID's fill,
 * with what PrismCast already offers there.
 */
function followAddress(urlInput: HTMLInputElement): void {

  updateSelectorSuggestions("add-url", "add-selectorList");

  const activePill = document.querySelector(".provider-pill.active");

  if(activePill && (activePill.getAttribute("data-url") !== urlInput.value)) {

    activePill.classList.remove("active");

    const profileSelect = document.getElementById("add-profile");

    if(profileSelect instanceof HTMLSelectElement) {

      profileSelect.disabled = false;
    }
  }

  const predefinedHint = document.getElementById("add-predefined-hint");

  if(!predefinedHint) {

    return;
  }

  const parsed = URL.parse(urlInput.value);

  if(!parsed) {

    predefinedHint.style.display = "none";

    return;
  }

  const parts = parsed.hostname.split(".");
  const conciseDomain = (parts.length > 2) ? parts.slice(-2).join(".") : parsed.hostname;
  const matches = selectorData().predefinedByDomain[conciseDomain];

  if(!matches || (matches.length === 0)) {

    predefinedHint.style.display = "none";

    return;
  }

  const names = matches.map((match) => "<strong>" + escapeHtml(match.name) + "</strong> (" + plural(match.serviceCount, "source") + ")");

  predefinedHint.innerHTML = names.join(", ") + " available as " + ((matches.length === 1) ? "a predefined channel" : "predefined channels") +
    ". <a href=\"#\" data-click-action=\"" + ACTIONS.openBrowseModal + "\" data-click-prevent-default>Browse predefined channels</a>";
  predefinedHint.style.display = "";
}

/* Fill the station ID when the channel selector matches a known entry carrying one, from the same selector data the suggestions read. The data-auto attribute marks
 * a value the fill wrote, and an edit of the user's clears it, so the fill never overwrites what the user entered.
 */
function fillStationId(selectorInput: HTMLInputElement, stationInput: HTMLInputElement): void {

  if(stationInput.value && !stationInput.hasAttribute("data-auto")) {

    return;
  }

  const urlInput = document.getElementById("add-url");

  if(!(urlInput instanceof HTMLInputElement) || !urlInput.value) {

    return;
  }

  const parsed = URL.parse(urlInput.value);

  if(!parsed) {

    return;
  }

  const entries = selectorData().channelSelectorsByDomain[parsed.hostname];

  if(!entries) {

    return;
  }

  const match = entries.find((entry) => entry.value === selectorInput.value);

  if(match?.stationId) {

    stationInput.value = match.stationId;
    stationInput.setAttribute("data-auto", "1");
  } else if(stationInput.hasAttribute("data-auto")) {

    stationInput.value = "";
    stationInput.removeAttribute("data-auto");
  }
}

/**
 * Starts the add form: the listeners that follow its address, with the suggestions its served address names, and that fill its station ID, and the actions of its
 * open, its close, its pills, its advanced fields and the profile reference.
 * @param signal - The page's signal, which owns the form's listeners.
 */
export function startAddForm(signal: AbortSignal): void {

  const urlInput = document.getElementById("add-url");

  if(urlInput instanceof HTMLInputElement) {

    urlInput.addEventListener("input", () => {

      followAddress(urlInput);
    }, { signal });

    updateSelectorSuggestions("add-url", "add-selectorList");
  }

  const selectorInput = document.getElementById("add-channelSelector");
  const stationInput = document.getElementById("add-stationId");

  if((selectorInput instanceof HTMLInputElement) && (stationInput instanceof HTMLInputElement)) {

    stationInput.addEventListener("input", () => {

      stationInput.removeAttribute("data-auto");
    }, { signal });

    selectorInput.addEventListener("input", () => {

      fillStationId(selectorInput, stationInput);
    }, { signal });
  }

  // Escape closes the add form as its Cancel does. A keydown a control inside the form has already handled, or one an input method is still composing, is left to
  // that control, so a control that takes its own Escape keeps it.
  registerAction(ACTIONS.closeChannelFormOnEscape, (_target, event) => {

    if(!(event instanceof KeyboardEvent) || (event.key !== "Escape") || event.isComposing || event.defaultPrevented) {

      return;
    }

    hideAddChannelForm();
  });

  registerAction(ACTIONS.hideAddChannelForm, () => {

    hideAddChannelForm();
  });

  registerAction(ACTIONS.selectServicePill, (target) => {

    selectServicePill(target);
  });

  registerAction(ACTIONS.showAddChannelForm, (_target, event) => {

    showAddChannelForm(event);
  });

  registerAction(ACTIONS.toggleAdvancedFields, (target) => {

    setAdvancedFields(target, !document.getElementById(attributeOf(target, "data-advanced-id"))?.classList.contains("show"));
  });

  registerAction(ACTIONS.toggleProfileReference, (target) => {

    toggleProfileReference(target);
  });
}
